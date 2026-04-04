#!/usr/bin/env python3
"""Cookstove MRV Pipeline — Step functions for n8n orchestration.

Data flow:
  1. SYNC     — refresh cookstove projects from Gold Standard + Verra APIs → MongoDB
  2. ENRICH   — for projects missing contacts: Apollo people search by company
  3. LINKEDIN — for projects with no email: find LinkedIn profiles via Google search
  4. VALIDATE — verify emails via Apollo match + SmartLead bounce check
  5. REPORT   — output pipeline state: how many ready, how many need work

Each step returns JSON to stdout for n8n to parse and route.

Usage:
  python cookstove_pipeline.py sync
  python cookstove_pipeline.py enrich [--limit=N]
  python cookstove_pipeline.py linkedin [--limit=N]
  python cookstove_pipeline.py validate [--limit=N]
  python cookstove_pipeline.py report
"""

import json
import sys
import time
from datetime import datetime, timezone
from collections import Counter

import certifi
import requests
from pymongo import MongoClient, UpdateOne

# ─── CONFIG ───────────────────────────────────────────────────────────────────

MONGODB_URI = "REDACTED_MONGODB_URL"
DB_NAME = "sierra_leone_mrv"
PROJECTS_COL = "global_projects"

APOLLO_API_KEY = "REDACTED_APOLLO_API_KEY"
APOLLO_BASE = "https://api.apollo.io/api/v1"

GS_API = "https://api.goldstandard.org/projects"
VERRA_API = "https://registry.verra.org/uiapi/resource/resource/search"

SL_API = "https://server.smartlead.ai/api/v1"
SL_KEY = "8907be23-8d73-4340-930a-71cf310caaa5_hpfuicw"

MRV_CAMPAIGNS = {
    "3111660": "v2 Enriched",
    "3078539": "Carbon Devs",
    "3067700": "Outreach Mar21",
    "3064331": "Late to Verify",
    "3083015": "Dossier Audit",
    "3082910": "Cookstove Audit",
}

COOKSTOVE_QUERY = {
    "project_type": {"$in": ["Energy Efficiency - Domestic", "EE households"]},
    "status": {"$nin": [
        "Validation Terminated", "Withdrawn", "Inactive",
        "Rejected by Administrator", "Registration and Crediting Terminated",
    ]},
}

DEAD_STATUSES = {
    "Validation Terminated", "Withdrawn", "Inactive",
    "Rejected by Administrator", "Registration and Crediting Terminated",
}


def get_db():
    client = MongoClient(MONGODB_URI, tlsCAFile=certifi.where())
    return client[DB_NAME]


def output(data):
    print(json.dumps(data, default=str))


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 1: SYNC — Refresh cookstove projects from registries
# ═══════════════════════════════════════════════════════════════════════════════

def step_select_and_check_emails():
    """Select cookstove projects → consolidate all email fields → check against SmartLead bounce data.

    1. Promote nested emails (enrichment.contacts.best_email) to best_email if missing
    2. Consolidate all_emails from pipe-separated + array fields
    3. Cross-check against SmartLead campaign bounce data
    4. Report: how many verified, bounced, unverified
    """
    db = get_db()
    col = db[PROJECTS_COL]

    # ── Step 1: Promote nested emails to best_email ──
    promoted = 0
    missing_best = col.find({
        **COOKSTOVE_QUERY,
        "enrichment.contacts.best_email": {"$exists": True, "$nin": [None, ""]},
        "$or": [{"best_email": {"$exists": False}}, {"best_email": None}, {"best_email": ""}],
    })

    ops = []
    for doc in missing_best:
        nested_email = doc.get("enrichment", {}).get("contacts", {}).get("best_email", "")
        nested_name = doc.get("enrichment", {}).get("contacts", {}).get("first_name", "")
        nested_last = doc.get("enrichment", {}).get("contacts", {}).get("last_name", "")
        nested_title = doc.get("enrichment", {}).get("contacts", {}).get("title", "")
        nested_linkedin = doc.get("enrichment", {}).get("contacts", {}).get("linkedin", "")

        if nested_email and "@" in nested_email:
            update = {"best_email": nested_email}
            if nested_name: update["first_name"] = nested_name
            if nested_last: update["last_name"] = nested_last
            if nested_title: update["contact_title"] = nested_title
            if nested_linkedin: update["contact_linkedin"] = nested_linkedin
            ops.append(UpdateOne({"_id": doc["_id"]}, {"$set": update}))
            promoted += 1

    if ops:
        col.bulk_write(ops, ordered=False)

    # ── Step 2: Consolidate all_emails — deduplicate across fields ──
    consolidated = 0
    docs_with_email = col.find({
        **COOKSTOVE_QUERY,
        "best_email": {"$exists": True, "$nin": [None, ""]},
    }, {"best_email": 1, "all_emails": 1, "enrichment.contacts.emails": 1})

    ops2 = []
    for doc in docs_with_email:
        all_set = set()
        # best_email
        be = doc.get("best_email", "")
        if be: all_set.add(be.strip().lower())
        # all_emails (pipe-separated)
        ae = doc.get("all_emails", "")
        if ae:
            for e in str(ae).split("|"):
                e = e.strip().lower()
                if e and "@" in e:
                    all_set.add(e)
        # enrichment.contacts.emails (array)
        ce = doc.get("enrichment", {}).get("contacts", {}).get("emails", [])
        if isinstance(ce, list):
            for e in ce:
                e = str(e).strip().lower()
                if e and "@" in e:
                    all_set.add(e)

        new_all = "|".join(sorted(all_set))
        if new_all != (doc.get("all_emails") or ""):
            ops2.append(UpdateOne({"_id": doc["_id"]}, {"$set": {"all_emails": new_all, "email_count": len(all_set)}}))
            consolidated += 1

    if ops2:
        col.bulk_write(ops2[:500], ordered=False)  # batch limit

    # ── Step 3: Cross-check SmartLead bounce data ──
    bounced_emails = set()
    verified_from_sl = 0
    bounced_from_sl = 0

    for cid in MRV_CAMPAIGNS:
        try:
            offset = 0
            while True:
                resp = requests.get(
                    f"{SL_API}/campaigns/{cid}/statistics",
                    params={"api_key": SL_KEY, "limit": 100, "offset": offset},
                    timeout=30,
                )
                if resp.status_code != 200:
                    break
                data = resp.json()
                batch = data.get("data", [])
                if not batch:
                    break

                for lead in batch:
                    email = (lead.get("lead_email") or "").lower()
                    if not email:
                        continue
                    if lead.get("is_bounced"):
                        bounced_emails.add(email)
                    elif lead.get("sent_time") and not lead.get("is_bounced"):
                        # Delivered = implicitly valid
                        col.update_one(
                            {"best_email": {"$regex": f"^{email}$", "$options": "i"},
                             "email_verification_status": {"$nin": ["Valid", "Invalid"]}},
                            {"$set": {"email_verification_status": "Valid", "email_verified_source": "smartlead_delivered"}},
                        )
                        verified_from_sl += 1

                total = int(data.get("total_stats", 0))
                offset += 100
                if offset >= total:
                    break
        except Exception:
            pass

    # Mark bounced emails
    if bounced_emails:
        for email in bounced_emails:
            col.update_one(
                {"best_email": {"$regex": f"^{email}$", "$options": "i"}},
                {"$set": {"email_verification_status": "Invalid", "email_verified_source": "smartlead_bounced"}},
            )
            bounced_from_sl += 1

    # ── Final counts ──
    total = col.count_documents(COOKSTOVE_QUERY)
    with_email = col.count_documents({**COOKSTOVE_QUERY, "best_email": {"$exists": True, "$nin": [None, ""]}})
    verified = col.count_documents({**COOKSTOVE_QUERY, "email_verification_status": "Valid"})
    invalid = col.count_documents({**COOKSTOVE_QUERY, "email_verification_status": "Invalid"})
    unverified = with_email - verified - invalid

    output({
        "step": "select_and_check_emails",
        "cookstove_total": total,
        "promoted_nested_emails": promoted,
        "consolidated_all_emails": consolidated,
        "smartlead_verified": verified_from_sl,
        "smartlead_bounced": bounced_from_sl,
        "with_email": with_email,
        "email_verified": verified,
        "email_invalid": invalid,
        "email_unverified": unverified,
        "missing_email": total - with_email,
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 2: ENRICH — Apollo people search for projects missing contacts
# ═══════════════════════════════════════════════════════════════════════════════

def step_enrich(limit=50):
    """Find contacts for cookstove projects that have a developer name but no email.
    Uses Apollo people/match and people/search APIs.
    """
    db = get_db()
    col = db[PROJECTS_COL]

    # Find cookstove projects missing email but with a developer name
    query = {
        **COOKSTOVE_QUERY,
        "project_developer": {"$exists": True, "$nin": [None, ""]},
        "$or": [
            {"best_email": {"$exists": False}},
            {"best_email": None},
            {"best_email": ""},
        ],
        "apollo_enrichment_status": {"$nin": ["enriched", "no_results", "exhausted"]},
    }

    projects = list(col.find(query).sort("estimated_annual_reductions", -1).limit(limit))

    enriched = 0
    no_results = 0
    errors = 0

    for proj in projects:
        developer = proj.get("project_developer", "")
        pid = proj.get("project_id", "")

        try:
            # Try Apollo org search first
            resp = requests.post(
                f"{APOLLO_BASE}/mixed_people/search",
                json={
                    "q_organization_name": developer,
                    "person_titles": ["CEO", "Director", "Manager", "Project Manager",
                                      "Managing Director", "Founder", "Head of Carbon",
                                      "Head of Sustainability", "Carbon Manager"],
                    "per_page": 3,
                },
                headers={"x-api-key": APOLLO_API_KEY, "Content-Type": "application/json"},
                timeout=15,
            )

            if resp.status_code != 200:
                errors += 1
                col.update_one({"_id": proj["_id"]}, {"$set": {"apollo_enrichment_status": "api_error"}})
                time.sleep(2)
                continue

            data = resp.json()
            people = data.get("people", [])

            if not people:
                no_results += 1
                col.update_one({"_id": proj["_id"]}, {"$set": {"apollo_enrichment_status": "no_results"}})
                time.sleep(1.2)
                continue

            # Take the best match (first result, highest seniority)
            person = people[0]
            email = person.get("email")
            linkedin = person.get("linkedin_url", "")

            update = {
                "apollo_enrichment_status": "enriched" if email else "no_email",
                "apollo_enriched_at": datetime.now(timezone.utc).isoformat(),
                "apollo_person_id": person.get("id", ""),
            }

            if email:
                update["best_email"] = email
                update["first_name"] = person.get("first_name", "")
                update["last_name"] = person.get("last_name", "")
                update["contact_title"] = person.get("title", "")
                update["contact_company"] = person.get("organization", {}).get("name", developer)
                enriched += 1

            if linkedin:
                update["contact_linkedin"] = linkedin

            col.update_one({"_id": proj["_id"]}, {"$set": update})
            time.sleep(1.2)  # Apollo rate limit: 50/min

        except Exception as e:
            errors += 1
            time.sleep(2)

    output({
        "step": "enrich",
        "processed": len(projects),
        "enriched_with_email": enriched,
        "no_results": no_results,
        "errors": errors,
        "remaining": col.count_documents(query) - len(projects),
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 3: LINKEDIN — Find LinkedIn profiles for projects with no email
# ═══════════════════════════════════════════════════════════════════════════════

def step_linkedin(limit=30):
    """For projects where Apollo found no email, try LinkedIn profile discovery
    via Google Custom Search, then re-attempt Apollo match with LinkedIn URL.
    """
    db = get_db()
    col = db[PROJECTS_COL]

    query = {
        **COOKSTOVE_QUERY,
        "project_developer": {"$exists": True, "$nin": [None, ""]},
        "$or": [
            {"best_email": {"$exists": False}},
            {"best_email": None},
            {"best_email": ""},
        ],
        "apollo_enrichment_status": {"$in": ["no_results", "no_email"]},
        "linkedin_searched": {"$ne": True},
    }

    projects = list(col.find(query).limit(limit))
    found_linkedin = 0
    found_email = 0

    for proj in projects:
        developer = proj.get("project_developer", "")
        pid = proj.get("project_id", "")

        try:
            # Google search for LinkedIn company page
            search_url = "https://www.google.com/search"
            resp = requests.get(search_url, params={
                "q": f'site:linkedin.com/company "{developer}" carbon OR cookstove OR energy',
                "num": 3,
            }, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)

            import re
            linkedin_urls = re.findall(r'linkedin\.com/(?:company|in)/[a-zA-Z0-9_-]+', resp.text)
            linkedin_url = f"https://www.{linkedin_urls[0]}" if linkedin_urls else ""

            update = {
                "linkedin_searched": True,
                "linkedin_searched_at": datetime.now(timezone.utc).isoformat(),
            }

            if linkedin_url:
                update["contact_linkedin"] = linkedin_url
                found_linkedin += 1

                # Re-try Apollo with LinkedIn URL
                apollo_resp = requests.post(
                    f"{APOLLO_BASE}/people/match",
                    json={"linkedin_url": linkedin_url, "reveal_personal_emails": False},
                    headers={"x-api-key": APOLLO_API_KEY, "Content-Type": "application/json"},
                    timeout=15,
                )

                if apollo_resp.status_code == 200:
                    person = apollo_resp.json().get("person", {})
                    email = person.get("email")
                    if email:
                        update["best_email"] = email
                        update["first_name"] = person.get("first_name", "")
                        update["last_name"] = person.get("last_name", "")
                        update["contact_title"] = person.get("title", "")
                        update["apollo_enrichment_status"] = "enriched_via_linkedin"
                        found_email += 1

            col.update_one({"_id": proj["_id"]}, {"$set": update})
            time.sleep(3)  # Respect Google rate limits

        except Exception:
            col.update_one({"_id": proj["_id"]}, {"$set": {"linkedin_searched": True}})
            time.sleep(3)

    output({
        "step": "linkedin",
        "processed": len(projects),
        "found_linkedin": found_linkedin,
        "found_email_via_linkedin": found_email,
        "remaining": col.count_documents(query) - len(projects),
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 4: VALIDATE — Verify emails via Apollo match
# ═══════════════════════════════════════════════════════════════════════════════

def step_validate(limit=50):
    """Validate emails that haven't been verified yet.
    Uses Apollo people/match to confirm email is deliverable.
    """
    db = get_db()
    col = db[PROJECTS_COL]

    query = {
        **COOKSTOVE_QUERY,
        "best_email": {"$exists": True, "$nin": [None, ""]},
        "email_verification_status": {"$nin": ["Valid", "Invalid", "verified"]},
    }

    projects = list(col.find(query).limit(limit))
    valid = 0
    invalid = 0
    unknown = 0

    for proj in projects:
        email = proj["best_email"]
        first = proj.get("first_name", "")
        last = proj.get("last_name", "")

        try:
            resp = requests.post(
                f"{APOLLO_BASE}/people/match",
                json={
                    "email": email,
                    "first_name": first,
                    "last_name": last,
                },
                headers={"x-api-key": APOLLO_API_KEY, "Content-Type": "application/json"},
                timeout=15,
            )

            if resp.status_code == 200:
                person = resp.json().get("person")
                if person:
                    email_status = person.get("email_status", "unknown")
                    if email_status in ("verified", "valid"):
                        status = "Valid"
                        valid += 1
                    elif email_status in ("invalid", "bounced"):
                        status = "Invalid"
                        invalid += 1
                    else:
                        status = "Unverified"
                        unknown += 1

                    col.update_one({"_id": proj["_id"]}, {"$set": {
                        "email_verification_status": status,
                        "email_verified_at": datetime.now(timezone.utc).isoformat(),
                    }})
                else:
                    unknown += 1
                    col.update_one({"_id": proj["_id"]}, {"$set": {
                        "email_verification_status": "Unverified",
                    }})

            time.sleep(1.2)

        except Exception:
            unknown += 1
            time.sleep(2)

    output({
        "step": "validate",
        "processed": len(projects),
        "valid": valid,
        "invalid": invalid,
        "unknown": unknown,
        "remaining": col.count_documents(query) - len(projects),
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 5: REPORT — Pipeline state
# ═══════════════════════════════════════════════════════════════════════════════

def step_report():
    """Full pipeline state report for cookstove segment."""
    db = get_db()
    col = db[PROJECTS_COL]

    total = col.count_documents(COOKSTOVE_QUERY)
    with_developer = col.count_documents({**COOKSTOVE_QUERY, "project_developer": {"$exists": True, "$nin": [None, ""]}})
    with_email = col.count_documents({**COOKSTOVE_QUERY, "best_email": {"$exists": True, "$nin": [None, ""]}})
    with_contact = col.count_documents({
        **COOKSTOVE_QUERY,
        "best_email": {"$exists": True, "$nin": [None, ""]},
        "first_name": {"$exists": True, "$nin": [None, ""]},
    })
    email_valid = col.count_documents({**COOKSTOVE_QUERY, "email_verification_status": "Valid"})
    email_invalid = col.count_documents({**COOKSTOVE_QUERY, "email_verification_status": "Invalid"})
    already_sent = col.count_documents({**COOKSTOVE_QUERY, "outreach_email_status": "sent"})

    # Apollo enrichment status
    apollo_enriched = col.count_documents({**COOKSTOVE_QUERY, "apollo_enrichment_status": "enriched"})
    apollo_no_results = col.count_documents({**COOKSTOVE_QUERY, "apollo_enrichment_status": "no_results"})
    apollo_pending = col.count_documents({
        **COOKSTOVE_QUERY,
        "project_developer": {"$exists": True, "$nin": [None, ""]},
        "apollo_enrichment_status": {"$nin": ["enriched", "no_results", "exhausted", "api_error", "no_email"]},
        "$or": [{"best_email": {"$exists": False}}, {"best_email": None}, {"best_email": ""}],
    })

    # Registry breakdown
    regs = list(col.aggregate([
        {"$match": COOKSTOVE_QUERY},
        {"$group": {"_id": "$registry", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]))

    # Status breakdown
    statuses = list(col.aggregate([
        {"$match": COOKSTOVE_QUERY},
        {"$group": {"_id": "$status", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 10},
    ]))

    output({
        "step": "report",
        "cookstove_projects": total,
        "with_developer_name": with_developer,
        "with_email": with_email,
        "with_full_contact": with_contact,
        "email_valid": email_valid,
        "email_invalid": email_invalid,
        "already_sent": already_sent,
        "ready_to_send": with_contact - already_sent,
        "enrichment": {
            "apollo_enriched": apollo_enriched,
            "apollo_no_results": apollo_no_results,
            "apollo_pending": apollo_pending,
        },
        "registries": {r["_id"]: r["count"] for r in regs},
        "statuses": {s["_id"]: s["count"] for s in statuses},
        "funnel": {
            "total_projects": total,
            "has_developer": with_developer,
            "has_email": with_email,
            "has_full_contact": with_contact,
            "email_verified": email_valid,
            "outreach_sent": already_sent,
        },
    })


# ─── CLI ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "report"
    flags = {}
    for a in sys.argv[2:]:
        if a.startswith("--"):
            k, _, v = a[2:].partition("=")
            flags[k] = v or "true"

    if cmd == "select-emails":
        step_select_and_check_emails()
    elif cmd == "enrich":
        step_enrich(limit=int(flags.get("limit", 50)))
    elif cmd == "linkedin":
        step_linkedin(limit=int(flags.get("limit", 30)))
    elif cmd == "validate":
        step_validate(limit=int(flags.get("limit", 50)))
    elif cmd == "report":
        step_report()
    else:
        output({"error": f"Unknown: {cmd}", "commands": ["sync", "enrich", "linkedin", "validate", "report"]})

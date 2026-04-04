#!/usr/bin/env python3
"""MRV Outreach — Step functions for n8n orchestration.

Each function is callable as a CLI step that n8n invokes via Execute Command.
Returns JSON to stdout for n8n to parse and route.

Usage:
  python mrv_steps.py segment [--limit=N] [--segment=NAME]
  python mrv_steps.py validate <segment_json_file>
  python mrv_steps.py generate <segment_name> <validated_json_file>
  python mrv_steps.py qa <segment_name> <generated_json_file>
  python mrv_steps.py save-batch <all_passed_json_file>
  python mrv_steps.py send <batch_id> <campaign_id>
  python mrv_steps.py monitor
  python mrv_steps.py audit
"""

import csv
import json
import re
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import certifi
import requests
from pymongo import MongoClient, UpdateOne

# ─── CONFIG ───────────────────────────────────────────────────────────────────

MONGODB_URI = "REDACTED_MONGODB_URL"
DB_NAME = "sierra_leone_mrv"
PROJECTS_COL = "global_projects"
BATCHES_COL = "outreach_batches"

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

DEAD_STATUSES = {
    "Validation Terminated", "Registration and Crediting Terminated",
    "Inactive", "Rejected by Administrator", "Withdrawn",
}

BATCH_DIR = Path("outreach_batches")
BATCH_DIR.mkdir(exist_ok=True)
STEP_DIR = Path("outreach_steps")
STEP_DIR.mkdir(exist_ok=True)

SEGMENTS = {
    "cookstove": {
        "label": "Cookstove & Household Energy",
        "query": {"methodology_family": {"$in": ["cookstove", "energy_efficiency"]}},
        "hook": "automated field data collection and usage monitoring",
    },
    "solar_wind": {
        "label": "Solar & Wind Energy",
        "query": {"methodology_family": {"$in": ["solar", "wind", "energy", "renewable"]}},
        "hook": "automated generation data pipelines and grid displacement calculations",
    },
    "forestry": {
        "label": "Forestry, REDD+ & ARR",
        "query": {"methodology_family": {"$in": ["forestry", "redd", "arr", "afolu"]}},
        "hook": "satellite-integrated monitoring and automated biomass calculations",
    },
    "biogas_waste": {
        "label": "Biogas & Waste Management",
        "query": {"methodology_family": {"$in": ["biogas", "waste", "methane"]}},
        "hook": "automated methane capture monitoring and feedstock tracking",
    },
    "water": {
        "label": "Water Purification",
        "query": {"methodology_family": {"$in": ["water"]}},
        "hook": "automated household survey data collection and distribution tracking",
    },
    "general": {
        "label": "Other Methodologies",
        "query": {"$or": [
            {"methodology_family": {"$exists": False}},
            {"methodology_family": None},
            {"methodology_family": ""},
            {"methodology_family": {"$nin": [
                "cookstove", "energy_efficiency", "solar", "wind", "energy",
                "renewable", "forestry", "redd", "arr", "afolu",
                "biogas", "waste", "methane", "water",
            ]}},
        ]},
        "hook": "automated MRV data collection and audit-ready dossier generation",
    },
}


def get_db():
    client = MongoClient(MONGODB_URI, tlsCAFile=certifi.where())
    return client[DB_NAME]


def output(data):
    """Print JSON to stdout for n8n to capture."""
    print(json.dumps(data, default=str))


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 1: SEGMENT
# ═══════════════════════════════════════════════════════════════════════════════

def step_segment(limit=0, segment_filter=""):
    db = get_db()
    col = db[PROJECTS_COL]

    base_query = {
        "best_email": {"$exists": True, "$nin": [None, ""]},
        "first_name": {"$exists": True, "$nin": [None, ""]},
        "status": {"$nin": list(DEAD_STATUSES)},
        "$or": [
            {"outreach_email_status": {"$exists": False}},
            {"outreach_email_status": {"$nin": ["sent", "sending", "approved"]}},
        ],
    }

    segs = SEGMENTS if not segment_filter else {k: v for k, v in SEGMENTS.items() if k == segment_filter}
    results = {}

    for seg_name, seg_def in segs.items():
        query = {**base_query, **seg_def["query"]}
        cursor = col.find(query).sort("lead_score", -1)
        if limit > 0:
            cursor = cursor.limit(max(limit // len(segs), 10))

        leads = []
        for doc in cursor:
            credit = doc.get("credit_total") or doc.get("total_credits_issued") or 0
            try:
                credit = int(float(str(credit).replace(",", "")))
            except (ValueError, TypeError):
                credit = 0

            leads.append({
                "project_id": doc.get("project_id", ""),
                "project_name": doc.get("name") or doc.get("project_name", ""),
                "first_name": doc.get("first_name", ""),
                "last_name": doc.get("last_name", ""),
                "best_email": doc.get("best_email", ""),
                "title": doc.get("contact_title", ""),
                "company": doc.get("project_developer") or doc.get("contact_company", ""),
                "country": doc.get("country", ""),
                "registry": doc.get("registry", ""),
                "status": doc.get("status", ""),
                "methodology": doc.get("methodology", ""),
                "methodology_family": doc.get("methodology_family", ""),
                "credit_total": credit,
                "credit_value_mid": doc.get("credit_value_mid", 0),
                "lead_score": doc.get("lead_score", 0),
                "segment": seg_name,
            })

        results[seg_name] = leads

    # Save each segment to a file for n8n to pass downstream
    segment_files = {}
    for seg_name, leads in results.items():
        path = STEP_DIR / f"segment_{seg_name}.json"
        with open(path, "w") as f:
            json.dump(leads, f, default=str)
        segment_files[seg_name] = {"count": len(leads), "file": str(path)}

    output({
        "step": "segment",
        "total": sum(len(v) for v in results.values()),
        "segments": segment_files,
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 2: VALIDATE
# ═══════════════════════════════════════════════════════════════════════════════

def step_validate(segment_name, leads):
    ready, blocked = [], []

    for lead in leads:
        reasons = []
        if not lead.get("first_name", "").strip(): reasons.append("no_name")
        if not lead.get("best_email", "").strip() or "@" not in lead.get("best_email", ""): reasons.append("no_email")
        if not lead.get("project_name", "").strip(): reasons.append("no_project")
        if not lead.get("credit_total") or lead["credit_total"] <= 0: reasons.append("no_credits")
        if not lead.get("country", "").strip(): reasons.append("no_country")

        if reasons:
            lead["_block_reasons"] = reasons
            blocked.append(lead)
        else:
            ready.append(lead)

    # Save ready leads for next step
    path = STEP_DIR / f"validated_{segment_name}.json"
    with open(path, "w") as f:
        json.dump(ready, f, default=str)

    output({
        "step": "validate",
        "segment": segment_name,
        "loaded": len(leads),
        "ready": len(ready),
        "blocked": len(blocked),
        "blocked_reasons": dict(Counter(r for lead in blocked for r in lead.get("_block_reasons", []))),
        "file": str(path),
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 3: GENERATE COPY
# ═══════════════════════════════════════════════════════════════════════════════

def step_generate(segment_name, leads):
    seg = SEGMENTS[segment_name]

    for i, lead in enumerate(leads):
        name = lead["first_name"]
        project = lead["project_name"]
        country = lead["country"]
        credits = f"{lead['credit_total']:,}"
        registry = lead.get("registry", "")
        status = lead.get("status", "").lower()

        lead["email_subject"] = f"{project} — quick question"

        variant = "direct" if i % 2 == 0 else "soft"
        lead["variant"] = variant
        cta = "Would a 15-minute call make sense to see if we can help?" if variant == "direct" else "Would you be open to a quick look at what we could do here?"

        if "registered" in status or "certified" in status or "listed" in status:
            status_line = f"{registry} shows it as {status} with {credits} credits issued"
            value_line = f"We help developers like you get through verification faster with {seg['hook']}."
        elif "development" in status or "validation" in status:
            status_line = f"it has {credits} credits in the pipeline and is in the {status} stage"
            value_line = f"We specialize in getting projects through verification — {seg['hook']} and VVB coordination."
        elif "renewal" in status:
            status_line = f"it's in crediting period renewal with {credits} credits on the line"
            value_line = f"We handle the renewal MRV and dossier prep — {seg['hook']}."
        else:
            status_line = f"it has {credits} credits and is currently {status}" if status else f"it has {credits} credits in the pipeline"
            value_line = f"We run MRV and verification support — {seg['hook']}."

        lead["email_body"] = (
            f"Hi {name},\n\n"
            f"I came across {project} in {country} — {status_line}.\n\n"
            f"{value_line}\n\n"
            f"{cta}\n\n"
            f"Travis Dayton\ntravis.dayton@realtimedata.ai"
        )

    path = STEP_DIR / f"generated_{segment_name}.json"
    with open(path, "w") as f:
        json.dump(leads, f, default=str)

    output({
        "step": "generate",
        "segment": segment_name,
        "count": len(leads),
        "variants": {"direct": sum(1 for l in leads if l["variant"] == "direct"), "soft": sum(1 for l in leads if l["variant"] == "soft")},
        "file": str(path),
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 4: QA CHECK
# ═══════════════════════════════════════════════════════════════════════════════

def step_qa(segment_name, leads):
    passed, failed = [], []
    seen_emails = set()

    for lead in leads:
        issues = []
        body = lead.get("email_body", "")
        subject = lead.get("email_subject", "")

        if "  " in body and "credits" in body.lower(): issues.append("blank_credits")
        if "{" in body or "None" in body: issues.append("template_placeholder")
        for enum in ["GOLD_STANDARD_CERTIFIED", "VCS_REGISTERED"]:
            if enum in body: issues.append(f"raw_enum"); break
        if body.startswith("Hi ,") or body.startswith("Hi  ,"): issues.append("missing_name")
        wc = len(body.split())
        if wc < 30: issues.append("too_short")
        if wc > 200: issues.append("too_long")
        if not subject.strip(): issues.append("no_subject")
        email = lead.get("best_email", "").lower()
        if email in seen_emails: issues.append("duplicate_email")
        seen_emails.add(email)

        if issues:
            lead["_qa_issues"] = issues
            failed.append(lead)
        else:
            passed.append(lead)

    path = STEP_DIR / f"qa_passed_{segment_name}.json"
    with open(path, "w") as f:
        json.dump(passed, f, default=str)

    output({
        "step": "qa",
        "segment": segment_name,
        "passed": len(passed),
        "failed": len(failed),
        "issues": dict(Counter(i for l in failed for i in l.get("_qa_issues", []))),
        "file": str(path),
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 5: SAVE BATCH
# ═══════════════════════════════════════════════════════════════════════════════

def step_save_batch(all_passed_files):
    """all_passed_files: dict of {segment_name: file_path}"""
    db = get_db()
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S") + "_" + uuid4().hex[:6]

    total_leads = []
    segment_summary = {}

    for seg_name, fpath in all_passed_files.items():
        with open(fpath) as f:
            leads = json.load(f)
        segment_summary[seg_name] = len(leads)
        for lead in leads:
            lead["_batch_id"] = batch_id
            lead["_segment"] = seg_name
            total_leads.append(lead)

    csv_path = BATCH_DIR / f"batch_{batch_id}.csv"
    if total_leads:
        fields = ["_segment", "variant", "first_name", "best_email", "company",
                   "project_name", "country", "credit_total", "registry", "status",
                   "email_subject", "email_body"]
        with open(csv_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(total_leads)

    db[BATCHES_COL].insert_one({
        "batch_id": batch_id,
        "status": "pending_review",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "total_leads": len(total_leads),
        "segments": segment_summary,
        "csv_path": str(csv_path),
    })

    # Sample emails for review
    samples = []
    for lead in total_leads[:3]:
        samples.append({
            "to": f"{lead['first_name']} <{lead['best_email']}>",
            "company": lead.get("company", ""),
            "segment": lead["_segment"],
            "variant": lead["variant"],
            "subject": lead["email_subject"],
            "body": lead["email_body"],
        })

    output({
        "step": "save_batch",
        "batch_id": batch_id,
        "total_leads": len(total_leads),
        "segments": segment_summary,
        "csv_path": str(csv_path),
        "samples": samples,
    })


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 6: SEND
# ═══════════════════════════════════════════════════════════════════════════════

def step_send(batch_id, campaign_id):
    db = get_db()
    batch = db[BATCHES_COL].find_one({"batch_id": batch_id})
    if not batch:
        output({"step": "send", "error": "batch_not_found"})
        return

    csv_path = Path(batch["csv_path"])
    if not csv_path.exists():
        output({"step": "send", "error": "csv_not_found"})
        return

    leads = []
    with open(csv_path) as f:
        for row in csv.DictReader(f):
            leads.append(row)

    uploaded, errors = 0, 0
    for i in range(0, len(leads), 100):
        chunk = leads[i:i + 100]
        sl_leads = [{
            "first_name": l["first_name"], "email": l["best_email"],
            "company_name": l.get("company", ""),
            "custom_fields": {
                "project_name": l.get("project_name", ""), "country": l.get("country", ""),
                "credit_total": l.get("credit_total", ""), "registry": l.get("registry", ""),
                "segment": l.get("_segment", ""), "variant": l.get("variant", ""),
                "batch_id": batch_id,
            },
        } for l in chunk]

        resp = requests.post(f"{SL_API}/campaigns/{campaign_id}/leads",
                             params={"api_key": SL_KEY}, json={"lead_list": sl_leads}, timeout=30)
        if resp.status_code == 200:
            uploaded += len(chunk)
        else:
            errors += len(chunk)

        if i + 100 < len(leads):
            time.sleep(2)

    db[BATCHES_COL].update_one({"batch_id": batch_id}, {"$set": {
        "status": "sent", "sent_at": datetime.now(timezone.utc).isoformat(),
        "campaign_id": campaign_id, "uploaded": uploaded, "errors": errors,
    }})

    pids = [l.get("project_id") for l in leads if l.get("project_id")]
    if pids:
        db[PROJECTS_COL].update_many({"project_id": {"$in": pids}}, {"$set": {
            "outreach_email_status": "sent",
            "outreach_sent_at": datetime.now(timezone.utc).isoformat(),
            "outreach_batch_id": batch_id, "outreach_campaign_id": campaign_id,
        }})

    output({"step": "send", "batch_id": batch_id, "campaign_id": campaign_id,
            "uploaded": uploaded, "errors": errors, "total": len(leads)})


# ═══════════════════════════════════════════════════════════════════════════════
# STEP 7: MONITOR
# ═══════════════════════════════════════════════════════════════════════════════

def step_monitor():
    metrics = {}
    for cid, cname in MRV_CAMPAIGNS.items():
        try:
            resp = requests.get(f"{SL_API}/campaigns/{cid}/analytics",
                                params={"api_key": SL_KEY}, timeout=30)
            if resp.status_code != 200: continue
            d = resp.json()
            sent = int(d.get("sent_count", 0))
            bounced = int(d.get("bounce_count", 0))
            delivered = sent - bounced
            opened = int(d.get("unique_open_count", d.get("open_count", 0)))
            replied = int(d.get("reply_count", 0))
            metrics[cid] = {
                "name": cname, "sent": sent, "delivered": delivered,
                "opened": opened, "replied": replied, "bounced": bounced,
                "open_rate": round(opened / max(delivered, 1) * 100, 1),
                "reply_rate": round(replied / max(delivered, 1) * 100, 1),
                "bounce_rate": round(bounced / max(sent, 1) * 100, 1),
            }
        except Exception:
            pass

    total_sent = sum(m["sent"] for m in metrics.values())
    total_replied = sum(m["replied"] for m in metrics.values())
    total_delivered = sum(m["delivered"] for m in metrics.values())

    output({
        "step": "monitor",
        "campaigns": metrics,
        "totals": {
            "sent": total_sent, "delivered": total_delivered,
            "replied": total_replied,
            "open_rate": round(sum(m["opened"] for m in metrics.values()) / max(total_delivered, 1) * 100, 1),
            "reply_rate": round(total_replied / max(total_delivered, 1) * 100, 1),
        },
    })


# ─── CLI ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    flags = {}
    positional = []
    for a in sys.argv[2:]:
        if a.startswith("--"):
            k, _, v = a[2:].partition("=")
            flags[k] = v or "true"
        else:
            positional.append(a)

    if cmd == "segment":
        step_segment(limit=int(flags.get("limit", 0)), segment_filter=flags.get("segment", ""))

    elif cmd == "validate":
        seg_name = positional[0]
        with open(positional[1]) as f:
            leads = json.load(f)
        step_validate(seg_name, leads)

    elif cmd == "generate":
        seg_name = positional[0]
        with open(positional[1]) as f:
            leads = json.load(f)
        step_generate(seg_name, leads)

    elif cmd == "qa":
        seg_name = positional[0]
        with open(positional[1]) as f:
            leads = json.load(f)
        step_qa(seg_name, leads)

    elif cmd == "save-batch":
        with open(positional[0]) as f:
            files = json.load(f)
        step_save_batch(files)

    elif cmd == "send":
        step_send(positional[0], positional[1])

    elif cmd == "monitor":
        step_monitor()

    else:
        print(json.dumps({"error": f"Unknown command: {cmd}", "commands": [
            "segment", "validate", "generate", "qa", "save-batch", "send", "monitor"
        ]}))

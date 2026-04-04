#!/usr/bin/env python3
"""Ghost CMS setup for Realtime Data Solutions — productized MRV services.

Creates all pages, posts, tags, tiers, and navigation via the Admin API.
Run once to bootstrap the site, then manage content from Ghost dashboard.

Usage: python ghost_setup.py
"""

import hmac
import hashlib
import time
import json
import base64
import requests

# ─── CONFIG ───────────────────────────────────────────────────────────────────

GHOST_URL = "https://realtime-data-solutions.ghost.io"
ADMIN_KEY = "69d123104ac0c800018336e0:dc1a97277a51993cf64a989e2b0605b16dd09ab657a0ec18c565144cfde9ec58"
API = f"{GHOST_URL}/ghost/api/admin"


def get_jwt():
    kid, secret = ADMIN_KEY.split(":")
    secret_bytes = bytes.fromhex(secret)
    header = base64.urlsafe_b64encode(
        json.dumps({"alg": "HS256", "typ": "JWT", "kid": kid}).encode()
    ).rstrip(b"=").decode()
    now = int(time.time())
    payload = base64.urlsafe_b64encode(
        json.dumps({"iat": now, "exp": now + 300, "aud": "/admin/"}).encode()
    ).rstrip(b"=").decode()
    signing_input = f"{header}.{payload}"
    sig = base64.urlsafe_b64encode(
        hmac.new(secret_bytes, signing_input.encode(), hashlib.sha256).digest()
    ).rstrip(b"=").decode()
    return f"{signing_input}.{sig}"


def headers():
    return {
        "Authorization": f"Ghost {get_jwt()}",
        "Content-Type": "application/json",
    }


def api_post(endpoint, data):
    r = requests.post(f"{API}/{endpoint}/", headers=headers(), json=data, timeout=30)
    if r.status_code in (200, 201):
        print(f"  + Created {endpoint}: {r.status_code}")
        return r.json()
    else:
        print(f"  ! Failed {endpoint}: {r.status_code} — {r.text[:200]}")
        return None


def api_put(endpoint, data):
    r = requests.put(f"{API}/{endpoint}/", headers=headers(), json=data, timeout=30)
    if r.status_code == 200:
        print(f"  ~ Updated {endpoint}: {r.status_code}")
        return r.json()
    else:
        print(f"  ! Failed {endpoint}: {r.status_code} — {r.text[:200]}")
        return None


def api_get(endpoint):
    r = requests.get(f"{API}/{endpoint}/", headers=headers(), timeout=30)
    return r.json() if r.status_code == 200 else {}


# ─── TAGS ─────────────────────────────────────────────────────────────────────

def create_tags():
    print("\n[Tags]")
    tags = [
        {"name": "Services", "slug": "services", "description": "Our productized service offerings"},
        {"name": "Case Studies", "slug": "case-studies", "description": "Real results from carbon credit projects"},
        {"name": "Carbon Credits", "slug": "carbon-credits", "description": "Carbon credit market insights and analysis"},
        {"name": "MRV", "slug": "mrv", "description": "Measurement, Reporting, and Verification"},
        {"name": "Verification", "slug": "verification", "description": "VVB coordination and audit preparation"},
        {"name": "Methodology", "slug": "methodology", "description": "Carbon credit methodology guides"},
        {"name": "Industry", "slug": "industry", "description": "Carbon market news and trends"},
    ]
    created = {}
    for tag in tags:
        result = api_post("tags", {"tags": [tag]})
        if result:
            created[tag["slug"]] = result["tags"][0]["id"]
    return created


# ─── PAGES ────────────────────────────────────────────────────────────────────

def create_pages(tag_ids):
    print("\n[Pages]")

    # ── About Page (replace default) ──
    # First delete the default about page
    existing = api_get("pages?filter=slug:about&limit=all")
    if existing.get("pages"):
        for p in existing["pages"]:
            pid = p.get("id")
            if pid:
                requests.delete(f"{API}/pages/{pid}/", headers=headers())
                print(f"  - Deleted default about page")

    about_html = """
<h2>We turn stalled carbon projects into revenue.</h2>
<p>Realtime Data Solutions builds the data infrastructure that carbon credit developers need to get from "registered" to "credits issued."</p>

<p>Most carbon projects stall after registration. The monitoring data isn't flowing, the verification dossier isn't ready, and the VVB audit keeps getting pushed. Meanwhile, millions in credit value sits unrealized.</p>

<p>We fix that.</p>

<h3>What we do</h3>
<ul>
<li><strong>Automated MRV data collection</strong> — continuous monitoring pipelines tailored to your methodology (cookstoves, solar, wind, REDD+, biogas, water purification)</li>
<li><strong>Audit-ready dossier generation</strong> — monitoring reports, emission calculations, and evidence packages structured to Gold Standard and Verra requirements</li>
<li><strong>VVB coordination</strong> — we prepare everything your verification body needs, reducing audit cycles from months to weeks</li>
<li><strong>Multi-project dashboards</strong> — one view across your entire portfolio: issuance readiness, data gaps, and pipeline value</li>
</ul>

<h3>Who we work with</h3>
<p>Carbon credit developers, project aggregators, and consultancies managing portfolios of 5-500+ projects across Gold Standard, Verra, and UNFCCC CDM registries.</p>

<h3>The numbers</h3>
<ul>
<li><strong>87,000+</strong> carbon projects in our intelligence database</li>
<li><strong>17,000+</strong> verified developer contacts</li>
<li><strong>Coverage across</strong> Gold Standard, Verra VCS, and UNFCCC CDM</li>
<li><strong>Methodologies:</strong> cookstoves, solar PV, wind, biogas, REDD+, ARR, water purification, waste-to-energy</li>
</ul>

<h3>Get in touch</h3>
<p>Travis Dayton, Founder<br>
<a href="mailto:travis.dayton@realtimedata.ai">travis.dayton@realtimedata.ai</a><br>
<a href="https://calendly.com/realtimedata/realtimedata-ai">Book a 15-minute call</a></p>
"""
    api_post("pages", {"pages": [{
        "title": "About",
        "slug": "about",
        "html": about_html,
        "status": "published",
        "meta_title": "About — Realtime Data Solutions | Carbon Credit MRV & Verification",
        "meta_description": "We build the data infrastructure that turns stalled carbon projects into issued credits. Automated MRV, audit-ready dossiers, VVB coordination.",
    }]})

    # ── Services Page ──
    services_html = """
<h2>Productized services for carbon credit developers</h2>
<p>Every service is scoped, priced, and designed to move your project from where it is now to credits issued. No open-ended consulting. No hourly billing. Clear deliverables.</p>

<hr>

<h3>Dossier Audit — Free</h3>
<p><em>Find out exactly what's blocking your project from verification.</em></p>
<p>We review your project against its registered methodology and identify every data gap, documentation issue, and compliance risk standing between you and credit issuance.</p>
<p><strong>What you get:</strong></p>
<ul>
<li>Gap analysis against your specific methodology (VM0007, AMS-II.G, ACM0002, etc.)</li>
<li>List of missing monitoring data points</li>
<li>Documentation readiness score</li>
<li>Estimated timeline and cost to reach verification</li>
</ul>
<p><strong>Timeline:</strong> 5 business days<br>
<strong>Price:</strong> Free — no commitment required<br>
<a href="https://calendly.com/realtimedata/realtimedata-ai">Request a Dossier Audit</a></p>

<hr>

<h3>Verification Sprint — $5,000</h3>
<p><em>Go from "registered" to "verification-ready" in 90 days.</em></p>
<p>We build your complete monitoring report, emission calculations, and evidence package — structured exactly how your VVB needs it.</p>
<p><strong>What you get:</strong></p>
<ul>
<li>Complete monitoring report per your methodology</li>
<li>Emission reduction calculations with supporting data</li>
<li>Evidence package (data sources, QA/QC records, calibration logs)</li>
<li>VVB submission package — ready to send</li>
<li>One round of VVB response handling</li>
</ul>
<p><strong>Timeline:</strong> 90 days<br>
<strong>Price:</strong> $5,000 per project<br>
<a href="https://calendly.com/realtimedata/realtimedata-ai">Start a Verification Sprint</a></p>

<hr>

<h3>Continuous MRV — $2,000/month</h3>
<p><em>Automated monitoring so you never scramble at verification time again.</em></p>
<p>We set up and maintain the data pipelines that continuously collect, validate, and store your monitoring data — ready for the next verification cycle.</p>
<p><strong>What you get:</strong></p>
<ul>
<li>Automated data collection pipelines tailored to your methodology</li>
<li>Real-time data quality monitoring and alerts</li>
<li>Quarterly monitoring summaries</li>
<li>Annual verification dossier generation</li>
<li>Multi-project portfolio dashboard</li>
</ul>
<p><strong>Timeline:</strong> Setup in 30 days, then ongoing<br>
<strong>Price:</strong> $2,000/month per project (volume discounts for 5+ projects)<br>
<a href="https://calendly.com/realtimedata/realtimedata-ai">Set up Continuous MRV</a></p>

<hr>

<h3>Portfolio Intelligence — Custom</h3>
<p><em>For aggregators and consultancies managing 10+ projects.</em></p>
<p>Full portfolio visibility: which projects are on track, which have data gaps, where the revenue bottleneck is, and what to prioritize next.</p>
<p><strong>What you get:</strong></p>
<ul>
<li>Everything in Continuous MRV — across your entire portfolio</li>
<li>Pipeline value tracking and forecasting</li>
<li>Cross-project methodology optimization</li>
<li>Dedicated account manager</li>
<li>Custom integrations (your registry accounts, your VVBs, your reporting tools)</li>
</ul>
<p><a href="https://calendly.com/realtimedata/realtimedata-ai">Let's talk about your portfolio</a></p>
"""
    api_post("pages", {"pages": [{
        "title": "Services",
        "slug": "services",
        "html": services_html,
        "status": "published",
        "tags": [{"id": tag_ids.get("services", "")}] if tag_ids.get("services") else [],
        "meta_title": "Services — Carbon Credit MRV & Verification | Realtime Data Solutions",
        "meta_description": "Productized MRV services for carbon credit developers. Dossier audits, verification sprints, continuous monitoring, and portfolio intelligence.",
    }]})


# ─── POSTS ────────────────────────────────────────────────────────────────────

def create_posts(tag_ids):
    print("\n[Posts]")

    # Delete default "Coming soon" post
    existing = api_get("posts?filter=slug:coming-soon&limit=all")
    if existing.get("posts"):
        for p in existing["posts"]:
            pid = p.get("id")
            if pid:
                requests.delete(f"{API}/posts/{pid}/", headers=headers())
                print(f"  - Deleted default coming-soon post")

    # ── Post 1: Why carbon projects stall (SEO piece) ──
    post1_html = """
<p>There are over 87,000 carbon credit projects registered across Gold Standard, Verra, and UNFCCC CDM. The majority are not issuing credits.</p>

<p>Not because they failed. Not because the methodology doesn't work. Because the MRV (Measurement, Reporting, and Verification) process broke down somewhere between registration and the first credit issuance.</p>

<h2>The pattern</h2>
<p>Here's what happens to most carbon projects after registration:</p>

<ol>
<li><strong>Registration succeeds.</strong> The project design document gets approved, the methodology is validated, and the project goes on the registry. Everyone celebrates.</li>
<li><strong>Monitoring starts... loosely.</strong> Someone is supposed to collect data. Field agents, IoT sensors, utility records — whatever the methodology requires. But there's no automated pipeline. Data sits in spreadsheets, WhatsApp groups, or someone's laptop.</li>
<li><strong>Verification gets pushed.</strong> When it's time to prepare the monitoring report, the data isn't ready. Gaps need filling, calculations need running, evidence needs compiling. The VVB audit gets rescheduled. Then rescheduled again.</li>
<li><strong>Credits don't issue.</strong> The project sits in limbo — registered but not earning. Meanwhile, the crediting period clock is ticking.</li>
</ol>

<h2>The cost</h2>
<p>A project with 100,000 credits per year at $5-15/tCO2e is leaving $500,000-$1,500,000 on the table for every year it doesn't issue. Across a portfolio of 10 projects, that's $5M-$15M in deferred revenue.</p>

<p>The verification itself costs $8,000-$15,000. The MRV preparation — collecting data, running calculations, building the dossier — costs another $10,000-$30,000 if done manually each cycle.</p>

<p>The bottleneck is never the methodology. It's the data infrastructure.</p>

<h2>What fixes it</h2>
<p>Projects that issue credits consistently have three things in place:</p>

<ol>
<li><strong>Automated data collection</strong> — monitoring data flows continuously, not in a scramble before audit time</li>
<li><strong>Methodology-specific calculations</strong> — emission reductions are computed automatically from collected data, with the exact formulas and parameters the methodology requires</li>
<li><strong>Audit-ready documentation</strong> — the monitoring report, evidence package, and QA/QC records are generated from the data, not assembled by hand</li>
</ol>

<p>This is what we build at Realtime Data Solutions. We call it automated MRV — and it turns a 6-12 month verification cycle into a 90-day sprint.</p>

<p>If your project is registered but not issuing, <a href="https://realtime-data-solutions.ghost.io/services/">check our services</a> or <a href="https://calendly.com/realtimedata/realtimedata-ai">book a free dossier audit</a>.</p>
"""
    api_post("posts", {"posts": [{
        "title": "Why 60% of registered carbon projects never issue credits",
        "slug": "why-carbon-projects-stall",
        "html": post1_html,
        "status": "published",
        "tags": [
            {"id": tag_ids.get("carbon-credits", "")},
            {"id": tag_ids.get("mrv", "")},
            {"id": tag_ids.get("verification", "")},
        ],
        "meta_title": "Why 60% of Registered Carbon Projects Never Issue Credits | Realtime Data Solutions",
        "meta_description": "Most carbon credit projects stall after registration. The bottleneck isn't the methodology — it's the MRV data infrastructure. Here's how to fix it.",
    }]})

    # ── Post 2: Methodology guide (SEO) ──
    post2_html = """
<p>If you're a project developer choosing between Gold Standard and Verra VCS, the verification process is where the real differences show up. Here's a practical comparison from the MRV side — what you'll actually need to prepare, how long it takes, and where projects get stuck.</p>

<h2>Registration</h2>

<table>
<thead><tr><th>Aspect</th><th>Gold Standard</th><th>Verra VCS</th></tr></thead>
<tbody>
<tr><td>Design document</td><td>Project Design Document (PDD)</td><td>Project Description (PD)</td></tr>
<tr><td>Validation</td><td>Required before registration</td><td>Required before registration</td></tr>
<tr><td>Stakeholder consultation</td><td>Mandatory — documented process</td><td>Mandatory — 30-day public comment</td></tr>
<tr><td>SDG impact</td><td>Required — must demonstrate 3+ SDGs</td><td>Optional but encouraged</td></tr>
<tr><td>Typical timeline</td><td>6-12 months</td><td>6-18 months</td></tr>
</tbody>
</table>

<h2>Monitoring requirements</h2>

<p>This is where most projects fail — not at registration, but at ongoing monitoring.</p>

<table>
<thead><tr><th>Requirement</th><th>Gold Standard</th><th>Verra VCS</th></tr></thead>
<tbody>
<tr><td>Monitoring plan</td><td>Part of PDD, methodology-specific</td><td>Part of PD, methodology-specific</td></tr>
<tr><td>Data collection</td><td>Continuous per monitoring plan</td><td>Continuous per monitoring plan</td></tr>
<tr><td>Reporting frequency</td><td>Annual (minimum)</td><td>Flexible — per crediting period</td></tr>
<tr><td>QA/QC requirements</td><td>Explicit — documented procedures</td><td>Explicit — documented procedures</td></tr>
</tbody>
</table>

<h2>Verification</h2>

<table>
<thead><tr><th>Aspect</th><th>Gold Standard</th><th>Verra VCS</th></tr></thead>
<tbody>
<tr><td>VVB selection</td><td>Must be GS-approved</td><td>Must be Verra-approved</td></tr>
<tr><td>Site visit</td><td>Usually required</td><td>Usually required (remote possible)</td></tr>
<tr><td>Typical cost</td><td>$8,000-$15,000</td><td>$8,000-$20,000</td></tr>
<tr><td>Timeline</td><td>3-6 months</td><td>3-9 months</td></tr>
<tr><td>Common blockers</td><td>Missing SDG evidence, incomplete monitoring data</td><td>Baseline recalculation, additionality challenges</td></tr>
</tbody>
</table>

<h2>Where projects get stuck</h2>

<p><strong>Gold Standard:</strong> The SDG impact documentation is where most developers underestimate the work. You need evidence — surveys, field data, photographic records — for each claimed SDG contribution. This is monitoring data that needs to flow alongside your emission data.</p>

<p><strong>Verra VCS:</strong> Baseline scenarios and additionality arguments face more scrutiny at verification. The monitoring data itself is similar, but VVBs often request additional supporting evidence around baseline assumptions.</p>

<h2>Our recommendation</h2>

<p>Regardless of registry, the projects that issue credits on schedule are the ones with automated MRV pipelines. Manual data collection and spreadsheet-based monitoring reports are the #1 reason verification cycles slip from 3 months to 12+ months.</p>

<p><a href="https://realtime-data-solutions.ghost.io/services/">See how our MRV services work across both registries.</a></p>
"""
    api_post("posts", {"posts": [{
        "title": "Gold Standard vs Verra VCS: a practical MRV comparison",
        "slug": "gold-standard-vs-verra-mrv",
        "html": post2_html,
        "status": "published",
        "tags": [
            {"id": tag_ids.get("methodology", "")},
            {"id": tag_ids.get("verification", "")},
            {"id": tag_ids.get("mrv", "")},
        ],
        "meta_title": "Gold Standard vs Verra VCS: MRV & Verification Comparison | Realtime Data Solutions",
        "meta_description": "Practical comparison of Gold Standard and Verra VCS from the MRV perspective. Monitoring requirements, verification costs, timelines, and where projects get stuck.",
    }]})


# ─── SETTINGS & NAVIGATION ───────────────────────────────────────────────────

def update_settings():
    print("\n[Settings]")
    settings = {
        "settings": [
            {"key": "title", "value": "Realtime Data Solutions"},
            {"key": "description", "value": "Automated MRV & verification for carbon credit developers"},
            {"key": "accent_color", "value": "#10b981"},
            {"key": "navigation", "value": json.dumps([
                {"label": "Home", "url": "/"},
                {"label": "Services", "url": "/services/"},
                {"label": "About", "url": "/about/"},
                {"label": "Blog", "url": "/tag/carbon-credits/"},
                {"label": "Book a Call", "url": "https://calendly.com/realtimedata/realtimedata-ai"},
            ])},
            {"key": "secondary_navigation", "value": json.dumps([
                {"label": "MRV", "url": "/tag/mrv/"},
                {"label": "Methodology", "url": "/tag/methodology/"},
                {"label": "Case Studies", "url": "/tag/case-studies/"},
            ])},
            {"key": "meta_title", "value": "Realtime Data Solutions — Carbon Credit MRV & Verification"},
            {"key": "meta_description", "value": "We build the data infrastructure that turns registered carbon projects into issued credits. Automated MRV, audit-ready dossiers, and VVB coordination for Gold Standard and Verra projects."},
            {"key": "og_title", "value": "Realtime Data Solutions — Carbon Credit MRV & Verification"},
            {"key": "og_description", "value": "Automated MRV and verification services for carbon credit developers. 87,000+ projects tracked. Free dossier audits."},
            {"key": "twitter_title", "value": "Realtime Data Solutions — Carbon Credit MRV"},
            {"key": "twitter_description", "value": "We turn stalled carbon projects into issued credits. Automated MRV, audit-ready dossiers, VVB coordination."},
        ]
    }
    api_put("settings", settings)


# ─── TIERS ────────────────────────────────────────────────────────────────────

def update_tiers():
    print("\n[Tiers]")
    tiers = api_get("tiers?limit=all")
    for tier in tiers.get("tiers", []):
        if tier["type"] == "free":
            api_put(f"tiers/{tier['id']}", {"tiers": [{
                "name": "Free",
                "description": "Free dossier audit + carbon market insights",
                "benefits": [
                    "Free dossier audit for your project",
                    "Weekly carbon credit market insights",
                    "Methodology guides and comparisons",
                    "Access to all blog content",
                ],
                "visibility": "public",
            }]})
        elif tier["type"] == "paid":
            api_put(f"tiers/{tier['id']}", {"tiers": [{
                "name": "MRV Partner",
                "description": "Priority access to MRV services + exclusive content",
                "monthly_price": 0,
                "yearly_price": 0,
                "benefits": [
                    "Priority scheduling for verification sprints",
                    "Quarterly portfolio health reports",
                    "Early access to new methodology support",
                    "Direct Slack/WhatsApp channel with our team",
                    "Volume pricing on all services",
                ],
                "visibility": "public",
            }]})


# ─── MAIN ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("Setting up Realtime Data Solutions on Ghost...")
    print(f"URL: {GHOST_URL}")

    update_settings()
    tag_ids = create_tags()
    create_pages(tag_ids)
    create_posts(tag_ids)
    update_tiers()

    print(f"\n{'='*60}")
    print(f"  SETUP COMPLETE")
    print(f"{'='*60}")
    print(f"  Site: {GHOST_URL}")
    print(f"  Admin: {GHOST_URL}/ghost/")
    print(f"  Services: {GHOST_URL}/services/")
    print(f"  About: {GHOST_URL}/about/")
    print(f"{'='*60}")

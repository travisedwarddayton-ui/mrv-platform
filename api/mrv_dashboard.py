#!/usr/bin/env python3
"""MRV Traction Dashboard — Live metrics from SmartLead + MongoDB.

Runs locally on http://localhost:8050
Pulls fresh data on load, auto-refreshes every 5 minutes.
"""

import json
import subprocess
import re
from collections import defaultdict, Counter
from datetime import datetime, timedelta

import dash
from dash import html, dcc, dash_table
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# ─── CONFIG ───────────────────────────────────────────────────────────
SL_KEY = "8907be23-8d73-4340-930a-71cf310caaa5_hpfuicw"
MRV_CAMPAIGNS = {
    "3111660": "v2 Enriched",
    "3078539": "Carbon Devs",
    "3067700": "Outreach Mar21",
    "3064331": "Late to Verify",
    "3083015": "Dossier Audit",
    "3082910": "Cookstove Audit",
}
DISQUALIFIED = {
    "michaela.sargent@evergreening.org", "noah@crossovervc.com",
    "andrea.vera@forliance.com",
}
REFRESH_MS = 5 * 60 * 1000  # 5 minutes


# ─── DATA PULL ────────────────────────────────────────────────────────
def pull_smartlead():
    """Pull all MRV leads from SmartLead."""
    all_leads = []
    for cid, cname in MRV_CAMPAIGNS.items():
        offset = 0
        while True:
            result = subprocess.run(
                ["curl", "-s",
                 "https://server.smartlead.ai/api/v1/campaigns/" + cid +
                 "/statistics?api_key=" + SL_KEY + "&limit=100&offset=" + str(offset)],
                capture_output=True, text=True
            )
            try:
                data = json.loads(result.stdout)
            except:
                break
            batch = data.get("data", [])
            if not batch:
                break
            for l in batch:
                l["_campaign"] = cname
            all_leads.extend(batch)
            total = int(data.get("total_stats", 0))
            offset += 100
            if offset >= total:
                break
    return all_leads


def enrich_replied(leads):
    """Get project details for replied leads."""
    details = {}
    for l in leads:
        if l.get("reply_time"):
            email = l.get("lead_email", "")
            if email in details:
                continue
            result = subprocess.run(
                ["curl", "-s",
                 "https://server.smartlead.ai/api/v1/leads/?api_key=" + SL_KEY + "&email=" + email],
                capture_output=True, text=True
            )
            try:
                ld = json.loads(result.stdout)
                cf = ld.get("custom_fields", {}) or {}
                details[email] = {
                    "credit_total": cf.get("credit_total", ""),
                    "credit_value": cf.get("credit_value_mid", ""),
                    "country": cf.get("country", ""),
                    "project": cf.get("project_name", ""),
                    "title": cf.get("title", ""),
                    "company": cf.get("company_name", "") or ld.get("company_name", ""),
                }
            except:
                pass
    return details


def parse_value(s):
    try:
        return float(str(s).replace(",", "").replace("$", ""))
    except:
        return 0


def compute_metrics(leads, details):
    """Compute all traction metrics."""
    now = datetime.utcnow()
    today = now.strftime("%Y-%m-%d")

    sent = [l for l in leads if l.get("sent_time")]
    bounced = [l for l in leads if l.get("is_bounced") or l.get("lead_category") == "Sender Originated Bounce"]
    delivered = len(sent) - len(bounced)
    opened = [l for l in leads if l.get("open_count", 0) > 0]
    clicked = [l for l in leads if l.get("click_count", 0) > 0]
    engaged = [l for l in leads if l.get("open_count", 0) >= 3 or l.get("click_count", 0) > 0]
    replied = [l for l in leads if l.get("reply_time")]
    today_sent = [l for l in sent if (l.get("sent_time") or "").startswith(today)]
    today_opened = [l for l in leads if (l.get("open_time") or "").startswith(today)]
    today_replied = [l for l in replied if (l.get("reply_time") or "").startswith(today)]

    # Qualified replies
    qualified = [l for l in replied if l.get("lead_email", "") not in DISQUALIFIED
                 and l.get("lead_category", "") not in ("Do Not Contact", "Out Of Office", "Wrong Person", "Sender Originated Bounce")]

    # Pipeline value
    pipeline = 0
    pipeline_credits = 0
    for l in qualified:
        d = details.get(l.get("lead_email", ""), {})
        pipeline += parse_value(d.get("credit_value", ""))
        pipeline_credits += parse_value(d.get("credit_total", ""))

    # Daily series
    daily = defaultdict(lambda: {"sent": 0, "opened": 0, "replied": 0, "bounced": 0, "engaged": 0})
    for l in sent:
        d = (l.get("sent_time") or "")[:10]
        if d:
            daily[d]["sent"] += 1
    for l in bounced:
        d = (l.get("sent_time") or "")[:10]
        if d:
            daily[d]["bounced"] += 1
    for l in opened:
        d = (l.get("open_time") or "")[:10]
        if d:
            daily[d]["opened"] += 1
    for l in replied:
        d = (l.get("reply_time") or "")[:10]
        if d:
            daily[d]["replied"] += 1
    for l in engaged:
        d = (l.get("open_time") or l.get("sent_time") or "")[:10]
        if d:
            daily[d]["engaged"] += 1

    # Campaign breakdown
    by_campaign = defaultdict(lambda: {"sent": 0, "delivered": 0, "opened": 0, "replied": 0, "engaged": 0, "pipeline": 0})
    for l in leads:
        c = l.get("_campaign", "?")
        if l.get("sent_time"):
            by_campaign[c]["sent"] += 1
            is_b = l.get("is_bounced") or l.get("lead_category") == "Sender Originated Bounce"
            if not is_b:
                by_campaign[c]["delivered"] += 1
            if l.get("open_count", 0) > 0:
                by_campaign[c]["opened"] += 1
            if l.get("open_count", 0) >= 3 or l.get("click_count", 0) > 0:
                by_campaign[c]["engaged"] += 1
            if l.get("reply_time"):
                by_campaign[c]["replied"] += 1
                d = details.get(l.get("lead_email", ""), {})
                by_campaign[c]["pipeline"] += parse_value(d.get("credit_value", ""))

    # Reply table
    reply_rows = []
    for l in sorted(replied, key=lambda x: x.get("reply_time", ""), reverse=True):
        email = l.get("lead_email", "")
        d = details.get(email, {})
        disq = email in DISQUALIFIED or l.get("lead_category", "") in ("Do Not Contact", "Out Of Office", "Wrong Person")
        reply_rows.append({
            "date": (l.get("reply_time") or "")[:10],
            "name": l.get("lead_name", ""),
            "email": email,
            "company": d.get("company", ""),
            "project": d.get("project", ""),
            "value": d.get("credit_value", ""),
            "campaign": l.get("_campaign", ""),
            "status": "DISQUALIFIED" if disq else "FOLLOW UP",
        })

    # Country breakdown for replied
    countries = Counter()
    for l in qualified:
        d = details.get(l.get("lead_email", ""), {})
        c = d.get("country", "Unknown")
        if c:
            countries[c] += 1

    return {
        "total_sent": len(sent),
        "delivered": delivered,
        "delivery_rate": round(delivered / max(len(sent), 1) * 100, 1),
        "total_opened": len(opened),
        "open_rate": round(len(opened) / max(delivered, 1) * 100, 1),
        "total_engaged": len(engaged),
        "engagement_rate": round(len(engaged) / max(delivered, 1) * 100, 1),
        "total_replied": len(replied),
        "reply_rate": round(len(replied) / max(delivered, 1) * 100, 1),
        "qualified_replies": len(qualified),
        "qualified_reply_rate": round(len(qualified) / max(delivered, 1) * 100, 2),
        "pipeline_value": pipeline,
        "pipeline_credits": pipeline_credits,
        "pipeline_per_email": round(pipeline / max(len(sent), 1), 2),
        "avg_deal_value": round(pipeline / max(len(qualified), 1), 0),
        "today_sent": len(today_sent),
        "today_opened": len(today_opened),
        "today_replied": len(today_replied),
        "total_bounced": len(bounced),
        "daily": dict(daily),
        "by_campaign": dict(by_campaign),
        "reply_rows": reply_rows,
        "countries": dict(countries),
        "calls_booked": 0,
        "deals_signed": 0,
    }


# ─── DASHBOARD ────────────────────────────────────────────────────────
app = dash.Dash(__name__)
app.title = "MRV Traction Dashboard"

def build_layout():
    leads = pull_smartlead()
    details = enrich_replied(leads)
    m = compute_metrics(leads, details)

    # ─── KPI CARDS ───
    def kpi(label, value, sub=""):
        return html.Div([
            html.Div(str(value), style={"fontSize": "32px", "fontWeight": "700", "color": "#1a2744", "lineHeight": "1"}),
            html.Div(label, style={"fontSize": "12px", "color": "#64748b", "marginTop": "4px"}),
            html.Div(sub, style={"fontSize": "11px", "color": "#94a3b8"}) if sub else html.Div(),
        ], style={"textAlign": "center", "padding": "16px", "background": "#fff", "borderRadius": "8px",
                  "boxShadow": "0 1px 3px rgba(0,0,0,0.08)", "flex": "1", "minWidth": "140px"})

    kpi_row = html.Div([
        kpi("Emails Sent", f"{m['total_sent']:,}", f"+{m['today_sent']} today"),
        kpi("Delivered", f"{m['delivery_rate']}%", f"{m['delivered']:,} emails"),
        kpi("Open Rate", f"{m['open_rate']}%", f"{m['total_opened']:,} opened"),
        kpi("Engaged", f"{m['engagement_rate']}%", f"{m['total_engaged']} leads (3+ opens)"),
        kpi("Reply Rate", f"{m['reply_rate']}%", f"{m['total_replied']} total"),
        kpi("Qualified Replies", str(m['qualified_replies']), f"{m['qualified_reply_rate']}% of delivered"),
        kpi("Pipeline", f"${m['pipeline_value']:,.0f}", f"{m['pipeline_credits']:,.0f} credits"),
        kpi("$/Email Sent", f"${m['pipeline_per_email']:,.0f}", f"${m['avg_deal_value']:,.0f} avg deal"),
    ], style={"display": "flex", "gap": "12px", "flexWrap": "wrap", "marginBottom": "20px"})

    # ─── FUNNEL ───
    funnel_fig = go.Figure(go.Funnel(
        y=["Contacted", "Delivered", "Opened", "Engaged (3+)", "Replied", "Qualified Reply", "Call Booked", "Deal Signed"],
        x=[m["total_sent"], m["delivered"], m["total_opened"], m["total_engaged"],
           m["total_replied"], m["qualified_replies"], m["calls_booked"], m["deals_signed"]],
        textinfo="value+percent initial",
        marker={"color": ["#2563eb", "#3b82f6", "#60a5fa", "#93c5fd", "#f59e0b", "#10b981", "#059669", "#047857"]},
    ))
    funnel_fig.update_layout(title="Steve Blank Funnel", height=350, margin=dict(l=20, r=20, t=40, b=20),
                             font=dict(size=12), plot_bgcolor="#fafafa", paper_bgcolor="#fafafa")

    # ─── DAILY VOLUME + REPLIES ───
    dates = sorted(m["daily"].keys())
    daily_fig = make_subplots(specs=[[{"secondary_y": True}]])
    daily_fig.add_trace(
        go.Bar(x=dates, y=[m["daily"][d]["sent"] for d in dates], name="Sent", marker_color="#93c5fd", opacity=0.7),
        secondary_y=False)
    daily_fig.add_trace(
        go.Bar(x=dates, y=[m["daily"][d]["opened"] for d in dates], name="Opened", marker_color="#3b82f6", opacity=0.7),
        secondary_y=False)
    daily_fig.add_trace(
        go.Scatter(x=dates, y=[m["daily"][d]["replied"] for d in dates], name="Replies",
                   mode="lines+markers", line=dict(color="#f59e0b", width=3), marker=dict(size=8)),
        secondary_y=True)
    daily_fig.update_layout(title="Daily Volume & Replies", height=300, barmode="overlay",
                            margin=dict(l=20, r=20, t=40, b=20), legend=dict(orientation="h", y=1.12),
                            plot_bgcolor="#fafafa", paper_bgcolor="#fafafa")
    daily_fig.update_yaxes(title_text="Emails", secondary_y=False)
    daily_fig.update_yaxes(title_text="Replies", secondary_y=True)

    # ─── CAMPAIGN COMPARISON ───
    camps = sorted(m["by_campaign"].keys())
    camp_fig = go.Figure()
    camp_fig.add_trace(go.Bar(x=camps, y=[m["by_campaign"][c]["sent"] for c in camps], name="Sent", marker_color="#93c5fd"))
    camp_fig.add_trace(go.Bar(x=camps, y=[m["by_campaign"][c]["opened"] for c in camps], name="Opened", marker_color="#3b82f6"))
    camp_fig.add_trace(go.Bar(x=camps, y=[m["by_campaign"][c]["engaged"] for c in camps], name="Engaged", marker_color="#f59e0b"))
    camp_fig.add_trace(go.Bar(x=camps, y=[m["by_campaign"][c]["replied"] for c in camps], name="Replied", marker_color="#10b981"))
    camp_fig.update_layout(title="Campaign Comparison", barmode="group", height=300,
                           margin=dict(l=20, r=20, t=40, b=20), legend=dict(orientation="h", y=1.12),
                           plot_bgcolor="#fafafa", paper_bgcolor="#fafafa")

    # ─── PIPELINE GAUGE ───
    gauge_fig = go.Figure(go.Indicator(
        mode="gauge+number+delta",
        value=m["pipeline_value"],
        number={"prefix": "$", "valueformat": ",.0f"},
        title={"text": "Pipeline Value"},
        gauge={
            "axis": {"range": [0, 10_000_000]},
            "bar": {"color": "#10b981"},
            "steps": [
                {"range": [0, 2_500_000], "color": "#fee2e2"},
                {"range": [2_500_000, 5_000_000], "color": "#fef3c7"},
                {"range": [5_000_000, 10_000_000], "color": "#d1fae5"},
            ],
        },
    ))
    gauge_fig.update_layout(height=250, margin=dict(l=20, r=20, t=40, b=20),
                            plot_bgcolor="#fafafa", paper_bgcolor="#fafafa")

    # ─── COUNTRY PIE ───
    country_fig = go.Figure(go.Pie(
        labels=list(m["countries"].keys()),
        values=list(m["countries"].values()),
        hole=0.4,
        marker={"colors": ["#2563eb", "#3b82f6", "#60a5fa", "#93c5fd", "#f59e0b", "#10b981", "#6366f1", "#ec4899"]},
    ))
    country_fig.update_layout(title="Qualified Replies by Country", height=250,
                              margin=dict(l=20, r=20, t=40, b=20),
                              plot_bgcolor="#fafafa", paper_bgcolor="#fafafa")

    # ─── REPLY TABLE ───
    reply_table = dash_table.DataTable(
        data=m["reply_rows"],
        columns=[
            {"name": "Date", "id": "date"},
            {"name": "Name", "id": "name"},
            {"name": "Company", "id": "company"},
            {"name": "Project", "id": "project"},
            {"name": "Value", "id": "value"},
            {"name": "Campaign", "id": "campaign"},
            {"name": "Status", "id": "status"},
        ],
        style_table={"overflowX": "auto"},
        style_cell={"textAlign": "left", "padding": "8px", "fontSize": "13px", "fontFamily": "system-ui"},
        style_header={"backgroundColor": "#1a2744", "color": "white", "fontWeight": "600"},
        style_data_conditional=[
            {"if": {"filter_query": '{status} = "FOLLOW UP"'}, "backgroundColor": "#d1fae5"},
            {"if": {"filter_query": '{status} = "DISQUALIFIED"'}, "backgroundColor": "#fee2e2", "color": "#991b1b"},
        ],
        sort_action="native",
        filter_action="native",
        page_size=20,
    )

    # ─── UNIT ECONOMICS TABLE ───
    unit_econ = dash_table.DataTable(
        data=[{
            "metric": "Pipeline / Email Sent",
            "value": f"${m['pipeline_per_email']:,.0f}",
        }, {
            "metric": "Avg Deal Value (per qualified reply)",
            "value": f"${m['avg_deal_value']:,.0f}",
        }, {
            "metric": "Cost per Email",
            "value": "$0.03 (SmartLead)",
        }, {
            "metric": "Emails per Qualified Reply",
            "value": str(round(m['delivered'] / max(m['qualified_replies'], 1))),
        }, {
            "metric": "Implied ROI per Qualified Reply",
            "value": f"${m['avg_deal_value']:,.0f} / ${round(m['delivered'] / max(m['qualified_replies'], 1) * 0.03, 2)} cost = {round(m['avg_deal_value'] / max(m['delivered'] / max(m['qualified_replies'], 1) * 0.03, 0.01)):,.0f}x",
        }],
        columns=[{"name": "Metric", "id": "metric"}, {"name": "Value", "id": "value"}],
        style_cell={"textAlign": "left", "padding": "10px", "fontSize": "14px", "fontFamily": "system-ui"},
        style_header={"backgroundColor": "#1a2744", "color": "white", "fontWeight": "600"},
    )

    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")

    return html.Div([
        # Header
        html.Div([
            html.H1("MRV Traction Dashboard", style={"margin": "0", "color": "#1a2744"}),
            html.Div(f"Last updated: {timestamp}", style={"color": "#94a3b8", "fontSize": "13px"}),
        ], style={"padding": "20px 24px 0", "display": "flex", "justifyContent": "space-between", "alignItems": "baseline"}),

        # KPIs
        html.Div(kpi_row, style={"padding": "16px 24px"}),

        # Charts row 1
        html.Div([
            html.Div(dcc.Graph(figure=funnel_fig), style={"flex": "1"}),
            html.Div(dcc.Graph(figure=gauge_fig), style={"flex": "1"}),
        ], style={"display": "flex", "gap": "12px", "padding": "0 24px"}),

        # Charts row 2
        html.Div([
            html.Div(dcc.Graph(figure=daily_fig), style={"flex": "2"}),
            html.Div(dcc.Graph(figure=country_fig), style={"flex": "1"}),
        ], style={"display": "flex", "gap": "12px", "padding": "0 24px"}),

        # Campaign comparison
        html.Div(dcc.Graph(figure=camp_fig), style={"padding": "0 24px"}),

        # Reply table
        html.Div([
            html.H3("All Replies", style={"color": "#1a2744", "marginBottom": "8px"}),
            reply_table,
        ], style={"padding": "16px 24px"}),

        # Unit economics
        html.Div([
            html.H3("Unit Economics", style={"color": "#1a2744", "marginBottom": "8px"}),
            unit_econ,
        ], style={"padding": "16px 24px"}),

        # Auto-refresh
        dcc.Interval(id="refresh", interval=REFRESH_MS, n_intervals=0),
    ], style={"backgroundColor": "#f1f5f9", "minHeight": "100vh", "fontFamily": "system-ui, -apple-system, sans-serif"})


app.layout = build_layout


if __name__ == "__main__":
    print("MRV Traction Dashboard → http://localhost:8050")
    app.run(debug=False, port=8050)

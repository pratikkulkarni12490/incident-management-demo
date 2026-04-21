"""Incident Management — Config UI & Live Monitor Backend"""

import os, json, logging
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from databricks.sdk import WorkspaceClient
from databricks import sql as dbsql

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("app")

app = FastAPI()

CATALOG = "incident_mgmt"
SQL_HTTP_PATH = os.getenv("DATABRICKS_SQL_WAREHOUSE_HTTP_PATH", "/sql/1.0/warehouses/aed513fadd7d8a50")

# Use Databricks SDK for auth (works with SP OAuth in Apps)
w = WorkspaceClient()


def get_token():
    """Get OAuth token from SDK auth provider."""
    auth = w.config.authenticate
    if callable(auth):
        provider = auth()
        if hasattr(provider, '__call__'):
            headers = {}
            provider(headers)
            return headers.get("Authorization", "").replace("Bearer ", "")
    # Fallback: try environment token
    return os.getenv("DATABRICKS_TOKEN", "")


def get_connection():
    cfg = w.config
    token = get_token()
    if not token:
        # Last resort: use the SP client credentials directly
        import requests
        host = cfg.host.rstrip("/")
        resp = requests.post(f"{host}/oidc/v1/token",
            data={"grant_type": "client_credentials", "scope": "all-apis"},
            auth=(cfg.client_id, cfg.client_secret))
        token = resp.json().get("access_token", "")
    return dbsql.connect(
        server_hostname=cfg.host.replace("https://", ""),
        http_path=SQL_HTTP_PATH,
        access_token=token,
    )


def run_query(query, params=None):
    try:
        conn = get_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(query)
            if cursor.description:
                columns = [d[0] for d in cursor.description]
                rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
                return rows
            return []
        finally:
            conn.close()
    except Exception as e:
        log.error(f"Query error: {e}\nQuery: {query[:200]}")
        return []


@app.get("/api/debug")
def debug():
    """Debug endpoint to check connectivity."""
    info = {
        "host": w.config.host,
        "http_path": SQL_HTTP_PATH,
        "auth_type": str(w.config.auth_type),
    }
    try:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT current_catalog(), current_schema()")
        info["current_context"] = [dict(zip([d[0] for d in cursor.description], r)) for r in cursor.fetchall()]
        cursor.execute("SHOW CATALOGS")
        info["catalogs"] = [dict(zip([d[0] for d in cursor.description], r)) for r in cursor.fetchall()]
        cursor.execute(f"SELECT count(*) as cnt FROM {CATALOG}.config.equipment")
        info["equipment_count"] = [dict(zip([d[0] for d in cursor.description], r)) for r in cursor.fetchall()]
        conn.close()
    except Exception as e:
        info["error"] = str(e)
        import traceback
        info["traceback"] = traceback.format_exc()
    return info


def run_update(query):
    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        return True
    finally:
        conn.close()


# ── API Endpoints ──

@app.get("/api/equipment")
def get_equipment():
    rows = run_query(f"SELECT * FROM {CATALOG}.config.equipment ORDER BY equipment_id")
    for r in rows:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
    return rows


@app.post("/api/equipment/update")
async def update_equipment(request: Request):
    body = await request.json()
    eid = body["equipment_id"]
    inject = "true" if body.get("inject_fault") else "false"
    fault_type = body.get("fault_type") or ""
    ft_sql = f"'{fault_type}'" if fault_type else "null"

    if inject == "true":
        run_update(f"""UPDATE {CATALOG}.config.equipment
            SET inject_fault = {inject}, fault_type = {ft_sql}, fault_start_time = current_timestamp()
            WHERE equipment_id = '{eid}'""")
    else:
        run_update(f"""UPDATE {CATALOG}.config.equipment
            SET inject_fault = false, fault_type = null, fault_start_time = null
            WHERE equipment_id = '{eid}'""")
    return {"ok": True}


@app.get("/api/sensors")
def get_sensors():
    rows = run_query(f"SELECT * FROM {CATALOG}.config.sensors ORDER BY equipment_id, sensor_id")
    return rows


@app.post("/api/sensors/update")
async def update_sensor(request: Request):
    body = await request.json()
    sid = body["sensor_id"]
    sets = []
    for field in ["alarm_low", "alarm_high", "trip_low", "trip_high", "anomaly_window_min",
                   "normal_min", "normal_max", "noise_pct"]:
        if field in body and body[field] is not None:
            sets.append(f"{field} = {body[field]}")
        elif field in body and body[field] is None:
            sets.append(f"{field} = null")
    if sets:
        run_update(f"UPDATE {CATALOG}.config.sensors SET {', '.join(sets)} WHERE sensor_id = '{sid}'")
    return {"ok": True}


@app.get("/api/fault_scenarios")
def get_fault_scenarios():
    rows = run_query(f"SELECT * FROM {CATALOG}.config.fault_scenarios ORDER BY equipment_id, fault_type")
    return rows


@app.get("/api/live/latest")
def get_latest_readings():
    rows = run_query(f"""
        WITH ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY sensor_id ORDER BY timestamp DESC) as rn
            FROM {CATALOG}.bronze.sensor_data
        )
        SELECT timestamp, sensor_id, equipment_id, sensor_name, value, unit_of_measure
        FROM ranked WHERE rn = 1
        ORDER BY equipment_id, sensor_id
    """)
    for r in rows:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
    return rows


@app.get("/api/live/anomalies")
def get_anomalies():
    rows = run_query(f"""
        SELECT * FROM {CATALOG}.silver.anomaly_events
        ORDER BY detected_at DESC LIMIT 50
    """)
    for r in rows:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
    return rows


@app.get("/api/live/trips")
def get_trips():
    rows = run_query(f"""
        SELECT * FROM {CATALOG}.silver.trip_events
        ORDER BY tripped_at DESC LIMIT 20
    """)
    for r in rows:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
    return rows


@app.get("/api/live/trend/{sensor_id}")
def get_sensor_trend(sensor_id: str, minutes: int = 30):
    rows = run_query(f"""
        SELECT timestamp, value
        FROM {CATALOG}.bronze.sensor_data
        WHERE sensor_id = '{sensor_id}'
          AND timestamp > current_timestamp() - INTERVAL {minutes} MINUTES
        ORDER BY timestamp
    """)
    for r in rows:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
    return rows


@app.get("/api/stats")
def get_stats():
    rows = run_query(f"""
        SELECT
            (SELECT COUNT(*) FROM {CATALOG}.bronze.sensor_data) as total_readings,
            (SELECT COUNT(*) FROM {CATALOG}.silver.anomaly_events) as total_anomalies,
            (SELECT COUNT(*) FROM {CATALOG}.silver.trip_events) as total_trips,
            (SELECT MAX(timestamp) FROM {CATALOG}.bronze.sensor_data) as last_reading
    """)
    if rows:
        r = rows[0]
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
        return r
    return {}


# ── Genie Chat ──

GENIE_SPACE_ID = "01f13d8cf02415e8acd3631001c36786"


def genie_do(method, path, body=None):
    """Call Genie API using SDK's internal HTTP client (handles SP auth correctly)."""
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    resp = w.genie._api.do(method,
        f"/api/2.0/genie/spaces/{GENIE_SPACE_ID}{path}",
        body=body, headers=headers)
    return resp


def genie_start_conversation(question):
    """Start a Genie conversation."""
    try:
        resp = genie_do("POST", "/start-conversation", body={"content": question})
        return {
            "conversation_id": resp.get("conversation_id"),
            "message_id": resp.get("message_id"),
        }
    except Exception as e:
        log.error(f"Genie start error: {e}")
        return {"error": str(e)}


def genie_create_message(conversation_id, question):
    """Send a follow-up message in a Genie conversation."""
    try:
        resp = genie_do("POST", f"/conversations/{conversation_id}/messages",
            body={"content": question})
        return {
            "conversation_id": resp.get("conversation_id", conversation_id),
            "message_id": resp.get("message_id") or resp.get("id"),
        }
    except Exception as e:
        log.error(f"Genie message error: {e}")
        return {"error": str(e)}


def genie_get_message(conversation_id, message_id):
    """Get message status and content."""
    try:
        return genie_do("GET", f"/conversations/{conversation_id}/messages/{message_id}")
    except Exception as e:
        log.error(f"Genie poll error: {e}")
        return {"error": str(e)}


def genie_get_query_result(conversation_id, message_id, attachment_index):
    """Get query result for a message attachment."""
    try:
        return genie_do("GET", f"/conversations/{conversation_id}/messages/{message_id}/query-result/{attachment_index}")
    except Exception as e:
        log.error(f"Genie query result error: {e}")
        return {"error": str(e)}


@app.post("/api/genie/start")
async def api_genie_start(request: Request):
    body = await request.json()
    return genie_start_conversation(body.get("question", ""))


@app.post("/api/genie/message")
async def api_genie_message(request: Request):
    body = await request.json()
    return genie_create_message(body.get("conversation_id"), body.get("question", ""))


@app.get("/api/genie/poll/{conversation_id}/{message_id}")
def api_genie_poll(conversation_id: str, message_id: str):
    return genie_get_message(conversation_id, message_id)


@app.get("/api/genie/query/{conversation_id}/{message_id}/{attachment_index}")
def api_genie_query(conversation_id: str, message_id: str, attachment_index: int):
    return genie_get_query_result(conversation_id, message_id, attachment_index)


# ── AI Investigation Agent ──

VS_INDEX = "incident_mgmt.knowledge.knowledge_base_index"
VS_ENDPOINT = "incident-mgmt-vs"
NOTIFY_EMAIL = "pratik.k12490@gmail.com"
INVESTIGATED_TRIPS = set()       # track event_ids already seen
INVESTIGATED_SENSORS = set()     # track equipment+sensor combos already investigated


def vector_search(query, num_results=5, filters=None):
    """Search the knowledge base using Vector Search."""
    try:
        results = w.vector_search_indexes.query_index(
            index_name=VS_INDEX,
            columns=["doc_id", "doc_type", "title", "equipment_id", "content"],
            query_text=query,
            num_results=num_results,
            filters_json=json.dumps(filters) if filters else None,
        )
        return [{"doc_id": r[0], "doc_type": r[1], "title": r[2],
                 "equipment_id": r[3], "content": r[4]}
                for r in results.result.data_array]
    except Exception as e:
        log.error(f"Vector Search error: {e}")
        return []


def get_sensor_timeline(equipment_id, minutes=30):
    """Get sensor data timeline before an event."""
    rows = run_query(f"""
        SELECT sd.timestamp, sd.sensor_id, sd.sensor_name, round(sd.value, 1) as value,
            sd.unit_of_measure, s.normal_max, s.alarm_high, s.trip_high
        FROM {CATALOG}.bronze.sensor_data sd
        JOIN {CATALOG}.config.sensors s ON sd.sensor_id = s.sensor_id
        WHERE sd.equipment_id = '{equipment_id}'
          AND sd.timestamp > current_timestamp() - INTERVAL {minutes} MINUTES
        ORDER BY sd.timestamp
    """)
    return rows


def get_recent_anomalies(equipment_id, hours=24):
    """Get recent anomalies for equipment."""
    rows = run_query(f"""
        SELECT detected_at, sensor_name, breach_type, round(breach_value, 1) as value,
            round(threshold, 1) as threshold, duration_sec, severity
        FROM {CATALOG}.silver.anomaly_events
        WHERE equipment_id = '{equipment_id}'
          AND detected_at > current_timestamp() - INTERVAL {hours} HOURS
        ORDER BY detected_at DESC
    """)
    return rows


def generate_investigation_report(trip_event):
    """Full AI investigation: Vector Search + LLM + report generation."""
    equip_id = trip_event.get("equipment_id", "")
    equip_name = trip_event.get("equipment_name", "")
    trigger_sensor = trip_event.get("trigger_sensor", "")
    trigger_name = trip_event.get("trigger_sensor_name", "")
    trigger_value = trip_event.get("value", 0)
    trip_limit = trip_event.get("trip_limit", 0)
    tripped_at = trip_event.get("tripped_at", "")
    breach_type = trip_event.get("breach_type", "")

    # 1. Search for relevant SOPs
    sop_query = f"{equip_name} {trigger_name} {breach_type} response procedure"
    sops = vector_search(sop_query, num_results=3)
    sop_context = "\n\n---\n\n".join([f"[{s['doc_id']}] {s['title']}\n{s['content']}" for s in sops if s['doc_type'] == 'SOP']) or "No SOPs found."

    # 2. Search for similar past incidents
    incident_query = f"{equip_id} {equip_name} {trigger_name} trip failure"
    past_incidents = vector_search(incident_query, num_results=3)
    incident_context = "\n\n---\n\n".join([f"[{s['doc_id']}] {s['title']}\n{s['content']}" for s in past_incidents if s['doc_type'] == 'INCIDENT']) or "No similar incidents found."

    # 3. Get sensor timeline
    timeline = get_sensor_timeline(equip_id, minutes=30)
    timeline_text = ""
    if timeline:
        for row in timeline[-20:]:  # last 20 readings
            ts = str(row.get('timestamp', ''))
            if hasattr(row.get('timestamp'), 'strftime'):
                ts = row['timestamp'].strftime('%H:%M:%S')
            timeline_text += f"  {ts} | {row['sensor_id']}: {row['value']} {row['unit_of_measure']}"
            if row.get('alarm_high') and row['value'] >= row['alarm_high']:
                timeline_text += " [ALARM]"
            if row.get('trip_high') and row['value'] >= row['trip_high']:
                timeline_text += " [TRIP]"
            timeline_text += "\n"

    # 4. Get anomalies before trip
    anomalies = get_recent_anomalies(equip_id, hours=2)
    anomaly_text = ""
    for a in anomalies[:10]:
        ts = str(a.get('detected_at', ''))
        if hasattr(a.get('detected_at'), 'strftime'):
            ts = a['detected_at'].strftime('%H:%M:%S')
        anomaly_text += f"  {ts} | {a['sensor_name']}: {a['breach_type']} ({a['value']} vs {a['threshold']}) — {a['severity']}\n"

    # 5. Generate report using Foundation Model
    prompt = f"""You are a senior process safety engineer investigating an equipment trip event at an Oil & Gas refinery.

EVENT DETAILS:
- Equipment: {equip_id} — {equip_name}
- Trip Time: {tripped_at}
- Trigger: {trigger_name} ({trigger_sensor}) reached {trigger_value}, exceeding {breach_type.replace('_',' ').lower()} limit of {trip_limit}

SENSOR DATA (30 minutes before trip):
{timeline_text or 'No timeline data available'}

ANOMALIES BEFORE TRIP:
{anomaly_text or 'No anomalies detected before trip'}

RELEVANT STANDARD OPERATING PROCEDURES:
{sop_context}

SIMILAR PAST INCIDENTS:
{incident_context}

Generate a comprehensive incident investigation report with these sections:

1. **EXECUTIVE SUMMARY** (2-3 sentences)
2. **EVENT TIMELINE** (reconstruct the sequence from sensor data showing how the event developed)
3. **ROOT CAUSE ANALYSIS** (5-Why analysis based on the sensor data patterns and SOP references)
4. **SIMILAR PAST INCIDENTS** (compare with past incidents, highlight patterns)
5. **IMMEDIATE CORRECTIVE ACTIONS** (what to do right now, reference specific SOPs)
6. **PREVENTIVE RECOMMENDATIONS** (how to prevent recurrence)
7. **RISK ASSESSMENT** (severity rating and justification)

Be specific. Reference actual sensor values, timestamps, SOP numbers, and past incident IDs. Format with clear headings and bullet points."""

    try:
        report_rows = run_query(f"""
            SELECT ai_query(
                'databricks-meta-llama-3-3-70b-instruct',
                '{prompt.replace("'", "''")}'
            ) as report
        """)
        report = report_rows[0]['report'] if report_rows else "Report generation failed."
    except Exception as e:
        log.error(f"AI report generation error: {e}")
        report = f"Report generation failed: {str(e)[:200]}"

    # Build full report with metadata
    full_report = {
        "event": trip_event,
        "report": report,
        "sops_referenced": [{"doc_id": s["doc_id"], "title": s["title"]} for s in sops if s["doc_type"] == "SOP"],
        "similar_incidents": [{"doc_id": s["doc_id"], "title": s["title"]} for s in past_incidents if s["doc_type"] == "INCIDENT"],
        "anomalies_before": anomalies[:5],
        "generated_at": str(tripped_at),
    }

    return full_report


REPORTS_DIR = "/tmp/reports"
os.makedirs(REPORTS_DIR, exist_ok=True)


def build_report_html(report):
    """Build well-formatted HTML for the investigation report."""
    import re

    event = report.get("event", {})
    equip_id = event.get("equipment_id", "?")
    equip_name = event.get("equipment_name", "?")
    tripped_at = event.get("tripped_at", "?")

    sops_html = "".join([f"<li><strong>{s['doc_id']}</strong>: {s['title']}</li>"
                         for s in report.get("sops_referenced", [])])
    incidents_html = "".join([f"<li><strong>{s['doc_id']}</strong>: {s['title']}</li>"
                              for s in report.get("similar_incidents", [])])
    anomalies_html = ""
    for a in report.get("anomalies_before", []):
        ts = str(a.get("detected_at", ""))
        anomalies_html += f"<tr><td>{ts}</td><td>{a.get('sensor_name','')}</td><td>{a.get('breach_type','')}</td><td>{a.get('value','')}</td><td>{a.get('severity','')}</td></tr>"

    report_text = report.get("report", "").replace("\n", "<br>")
    report_text = re.sub(r'\*\*(.+?)\*\*', r'<strong>\1</strong>', report_text)

    return f"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<style>
  @page {{ size: A4; margin: 20mm; }}
  body {{ font-family: 'Segoe UI', Arial, sans-serif; color: #333; margin: 0; padding: 0; }}
  .container {{ max-width: 100%; }}
  .header {{ background: #b71c1c; color: white; padding: 28px 32px; margin: -20mm -20mm 24px -20mm; }}
  .header h1 {{ margin: 0; font-size: 22px; font-weight: 700; }}
  .header p {{ margin: 8px 0 0; opacity: 0.9; font-size: 13px; }}
  .meta-grid {{ display: flex; gap: 16px; margin-bottom: 28px; flex-wrap: wrap; }}
  .meta-card {{ flex: 1; min-width: 160px; background: #f8f8f8; border: 1px solid #e0e0e0; border-radius: 6px; padding: 12px 16px; }}
  .meta-card .label {{ font-size: 10px; color: #999; text-transform: uppercase; letter-spacing: 0.5px; }}
  .meta-card .value {{ font-size: 16px; font-weight: 700; color: #333; margin-top: 4px; }}
  .meta-card .value.red {{ color: #b71c1c; }}
  .section {{ margin-bottom: 28px; page-break-inside: avoid; }}
  .section h2 {{ color: #b71c1c; font-size: 15px; border-bottom: 2px solid #e0e0e0; padding-bottom: 6px; margin: 0 0 14px 0; text-transform: uppercase; letter-spacing: 0.5px; }}
  .report-content {{ font-size: 13px; line-height: 1.8; color: #444; }}
  .report-content strong {{ color: #222; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 12px; margin-top: 8px; }}
  th {{ background: #f0f0f0; text-align: left; padding: 8px 10px; font-size: 10px; text-transform: uppercase; color: #666; border-bottom: 2px solid #ddd; }}
  td {{ padding: 6px 10px; border-bottom: 1px solid #eee; }}
  tr:nth-child(even) {{ background: #fafafa; }}
  ul {{ padding-left: 20px; margin: 8px 0; }}
  li {{ margin-bottom: 6px; font-size: 13px; }}
  .footer {{ margin-top: 40px; padding-top: 16px; border-top: 1px solid #ddd; font-size: 11px; color: #999; text-align: center; }}
  .watermark {{ position: fixed; top: 50%; left: 50%; transform: translate(-50%, -50%) rotate(-30deg); font-size: 80px; color: rgba(0,0,0,0.03); font-weight: 900; z-index: -1; }}
</style>
</head>
<body>
<div class="watermark">CONFIDENTIAL</div>
<div class="container">
  <div class="header">
    <h1>INCIDENT INVESTIGATION REPORT</h1>
    <p>Equipment Trip — {equip_id} — {equip_name} | {tripped_at}</p>
  </div>

  <div class="meta-grid">
    <div class="meta-card"><div class="label">Equipment</div><div class="value">{equip_id} — {equip_name}</div></div>
    <div class="meta-card"><div class="label">Trip Time</div><div class="value">{tripped_at}</div></div>
    <div class="meta-card"><div class="label">Trigger Sensor</div><div class="value">{event.get('trigger_sensor_name','')} ({event.get('trigger_sensor','')})</div></div>
    <div class="meta-card"><div class="label">Trip Value</div><div class="value red">{event.get('value','')} (limit: {event.get('trip_limit','')})</div></div>
  </div>

  <div class="section">
    <h2>AI Investigation Report</h2>
    <div class="report-content">{report_text}</div>
  </div>

  {'<div class="section"><h2>Anomalies Before Trip</h2><table><tr><th>Time</th><th>Sensor</th><th>Type</th><th>Value</th><th>Severity</th></tr>' + anomalies_html + '</table></div>' if anomalies_html else ''}

  <div class="section">
    <h2>Referenced Standard Operating Procedures</h2>
    <ul>{sops_html or '<li>No SOPs matched</li>'}</ul>
  </div>

  <div class="section">
    <h2>Similar Past Incidents</h2>
    <ul>{incidents_html or '<li>No similar incidents found</li>'}</ul>
  </div>

  <div class="footer">
    Generated by Plant Operations Intelligence — AI Incident Management System<br>
    This is an AI-generated report. Engineer review and sign-off required before submission.<br>
    Report ID: {event.get('event_id', 'N/A')}
  </div>
</div>
</body>
</html>"""


def generate_pdf_report(report):
    """Generate PDF from investigation report and return the filename."""
    import re

    event = report.get("event", {})
    equip_id = event.get("equipment_id", "unknown")
    event_id = event.get("event_id", "unknown")

    # Generate clean filename
    safe_id = re.sub(r'[^a-zA-Z0-9_-]', '_', f"{equip_id}_{event_id}")
    html_path = os.path.join(REPORTS_DIR, f"{safe_id}.html")
    pdf_filename = f"{safe_id}.pdf"
    pdf_path = os.path.join(REPORTS_DIR, pdf_filename)

    # Build HTML
    html_content = build_report_html(report)

    # Save HTML version (always works)
    with open(html_path, "w") as f:
        f.write(html_content)

    # Try generating PDF using weasyprint or fallback to HTML
    try:
        from weasyprint import HTML
        HTML(string=html_content).write_pdf(pdf_path)
        log.info(f"📄 PDF report generated: {pdf_path}")
        return pdf_filename
    except ImportError:
        log.info("weasyprint not available, using HTML report")

    # Fallback: use the HTML file directly
    html_filename = f"{safe_id}.html"
    log.info(f"📄 HTML report generated: {html_path}")
    return html_filename


def send_email_report(report):
    """Generate PDF/HTML report and store it."""
    try:
        filename = generate_pdf_report(report)
        event = report.get("event", {})
        equip_id = event.get("equipment_id", "?")
        log.info(f"📄 Report generated for {equip_id}: {filename}")
        return filename
    except Exception as e:
        log.error(f"Report generation error: {e}")
        return None


def store_investigation(report, report_filename=None):
    """Store investigation report in Delta table."""
    try:
        event = report.get("event", {})
        report_text = report.get("report", "").replace("'", "''")
        sops = json.dumps(report.get("sops_referenced", [])).replace("'", "''")
        incidents = json.dumps(report.get("similar_incidents", [])).replace("'", "''")
        fname = (report_filename or "").replace("'", "''")

        run_update(f"""
            INSERT INTO {CATALOG}.silver.investigations
            (event_id, equipment_id, equipment_name, tripped_at, trigger_sensor,
             trigger_value, trip_limit, report, sops_referenced, similar_incidents,
             report_file, generated_at)
            VALUES (
                '{event.get("event_id", "")}',
                '{event.get("equipment_id", "")}',
                '{event.get("equipment_name", "")}',
                '{event.get("tripped_at", "")}',
                '{event.get("trigger_sensor", "")}',
                {event.get("value", 0)},
                {event.get("trip_limit", 0)},
                '{report_text}',
                '{sops}',
                '{incidents}',
                '{fname}',
                current_timestamp()
            )
        """)
        return True
    except Exception as e:
        log.error(f"Store investigation error: {e}")
        return False


# Create investigations table on startup
try:
    run_update(f"DROP TABLE IF EXISTS {CATALOG}.silver.investigations")
    run_update(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.silver.investigations (
            event_id STRING, equipment_id STRING, equipment_name STRING,
            tripped_at STRING, trigger_sensor STRING, trigger_value DOUBLE,
            trip_limit DOUBLE, report STRING, sops_referenced STRING,
            similar_incidents STRING, report_file STRING, generated_at TIMESTAMP
        ) USING DELTA
    """)
except:
    pass


@app.post("/api/investigate")
async def api_investigate(request: Request):
    """Trigger AI investigation for a trip event."""
    body = await request.json()
    trip_event = body.get("trip_event", body)
    report = generate_investigation_report(trip_event)
    report_filename = send_email_report(report)
    report["report_file"] = report_filename
    store_investigation(report, report_filename)
    return report


@app.get("/api/report/{filename}")
def api_serve_report(filename: str):
    """Serve a generated report file (PDF or HTML)."""
    from fastapi.responses import FileResponse
    filepath = os.path.join(REPORTS_DIR, filename)
    if not os.path.exists(filepath):
        return JSONResponse({"error": "Report not found"}, status_code=404)
    if filename.endswith(".pdf"):
        return FileResponse(filepath, media_type="application/pdf", filename=filename)
    return FileResponse(filepath, media_type="text/html", filename=filename)


@app.get("/api/investigations")
def api_get_investigations():
    """Get all past investigation reports."""
    rows = run_query(f"""
        SELECT event_id, equipment_id, equipment_name, tripped_at,
            trigger_sensor, trigger_value, trip_limit, report,
            sops_referenced, similar_incidents, report_file, generated_at
        FROM {CATALOG}.silver.investigations
        ORDER BY generated_at DESC
        LIMIT 20
    """)
    for r in rows:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat() if v else None
    return rows


@app.get("/api/investigate/auto")
def api_auto_investigate():
    """Check for new trips and auto-investigate. Called by refresh loop."""
    trips = run_query(f"""
        SELECT * FROM {CATALOG}.silver.trip_events
        ORDER BY tripped_at DESC LIMIT 5
    """)
    new_investigations = []
    for trip in trips:
        eid = trip.get("event_id", "")
        equip_id = trip.get("equipment_id", "")
        sensor_id = trip.get("trigger_sensor", "")
        sensor_key = f"{equip_id}:{sensor_id}"

        # Skip if already seen this event OR already investigated this equipment+sensor combo
        if eid in INVESTIGATED_TRIPS:
            continue
        INVESTIGATED_TRIPS.add(eid)

        # Only generate ONE investigation per equipment+sensor — skip repeated trips on same sensor
        if sensor_key in INVESTIGATED_SENSORS:
            log.info(f"⏭️ Skipping trip {eid} — already investigated {sensor_key}")
            continue
        INVESTIGATED_SENSORS.add(sensor_key)

        # Serialize datetime
        for k, v in trip.items():
            if hasattr(v, 'isoformat'):
                trip[k] = v.isoformat() if v else None
        log.info(f"🔍 Auto-investigating trip: {eid} on {equip_id} sensor {sensor_id}")
        try:
            report = generate_investigation_report(trip)
            report_filename = send_email_report(report)
            report["report_file"] = report_filename
            store_investigation(report, report_filename)
            new_investigations.append({"event_id": eid, "equipment_id": equip_id})
        except Exception as e:
            log.error(f"Auto-investigation failed for {eid}: {e}")
    return {"investigated": new_investigations}


# ── Frontend ──

@app.get("/", response_class=HTMLResponse)
def index():
    with open(os.path.join(os.path.dirname(__file__), "index.html")) as f:
        return f.read()

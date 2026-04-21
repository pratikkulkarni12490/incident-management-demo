#!/bin/bash
set -e

# ────────────────────────────────────────────────────────────────────────────
# AI Incident Management — Teardown Script
# Removes all resources created by deploy.sh
# ────────────────────────────────────────────────────────────────────────────

PROFILE=""
while [[ $# -gt 0 ]]; do
  case $1 in
    --profile) PROFILE="$2"; shift 2;;
    *) echo "Unknown: $1"; exit 1;;
  esac
done

if [[ -z "$PROFILE" ]]; then echo "Usage: $0 --profile <profile>"; exit 1; fi

echo "Tearing down AI Incident Management demo..."

WORKSPACE_HOST=$(databricks auth describe --profile $PROFILE 2>&1 | grep "Host:" | awk '{print $2}')
TOKEN=$(databricks auth token --profile $PROFILE -o json | python3 -c "import json,sys; print(json.load(sys.stdin).get('access_token',''))")

# Stop all running jobs
echo "Stopping running jobs..."
python3 -c "
import json, urllib.request
token = '$TOKEN'
host = '$WORKSPACE_HOST'.rstrip('/')
req = urllib.request.Request(f'{host}/api/2.1/jobs/runs/list?active_only=true&limit=20',
    headers={'Authorization': f'Bearer {token}'})
resp = urllib.request.urlopen(req)
runs = json.loads(resp.read()).get('runs', [])
for r in runs:
    name = r.get('run_name', '')
    if 'incident' in name.lower() or 'producer' in name.lower() or 'knowledge' in name.lower() or 'setup' in name.lower():
        rid = r['run_id']
        try:
            payload = json.dumps({'run_id': rid}).encode()
            req2 = urllib.request.Request(f'{host}/api/2.1/jobs/runs/cancel', data=payload,
                headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
            urllib.request.urlopen(req2)
            print(f'  Cancelled: {name} (run {rid})')
        except: pass
"

# Delete app
echo "Deleting app..."
python3 -c "
import urllib.request
try:
    req = urllib.request.Request('$WORKSPACE_HOST/api/2.0/apps/incident-management', method='DELETE',
        headers={'Authorization': 'Bearer $TOKEN'})
    urllib.request.urlopen(req)
    print('  App deleted')
except Exception as e: print(f'  App delete: {e}')
"

# Delete Vector Search index and endpoint
echo "Deleting Vector Search..."
python3 -c "
from databricks.sdk import WorkspaceClient
w = WorkspaceClient(profile='$PROFILE')
try: w.vector_search_indexes.delete_index('incident_mgmt.knowledge.knowledge_base_index'); print('  Index deleted')
except: pass
try: w.vector_search_endpoints.delete_endpoint('incident-mgmt-vs'); print('  Endpoint deleted')
except: pass
"

# Drop catalog
echo "Dropping catalog..."
python3 -c "
import json, urllib.request
payload = json.dumps({'warehouse_id': '', 'statement': 'DROP CATALOG IF EXISTS incident_mgmt CASCADE', 'wait_timeout': '30s'}).encode()
# Find a warehouse
req = urllib.request.Request('$WORKSPACE_HOST/api/2.0/sql/warehouses', headers={'Authorization': 'Bearer $TOKEN'})
wh = json.loads(urllib.request.urlopen(req).read()).get('warehouses', [])
if wh:
    wid = wh[0]['id']
    payload = json.dumps({'warehouse_id': wid, 'statement': 'DROP CATALOG IF EXISTS incident_mgmt CASCADE', 'wait_timeout': '30s'}).encode()
    req2 = urllib.request.Request('$WORKSPACE_HOST/api/2.0/sql/statements/', data=payload,
        headers={'Authorization': 'Bearer $TOKEN', 'Content-Type': 'application/json'})
    urllib.request.urlopen(req2)
    print('  Catalog dropped')
"

echo "Teardown complete."

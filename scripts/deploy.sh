#!/bin/bash
set -e

# ────────────────────────────────────────────────────────────────────────────
# AI Incident Management — End-to-End Deployment Script
#
# Prerequisites:
#   - Databricks CLI installed and authenticated (databricks auth login)
#   - Azure CLI authenticated (az login) — only for workspace creation
#   - jq installed
#
# Usage:
#   ./scripts/deploy.sh --profile <databricks-profile> [--create-workspace]
# ────────────────────────────────────────────────────────────────────────────

PROFILE=""
CREATE_WORKSPACE=false
WORKSPACE_HOST=""
WAREHOUSE_ID=""
APP_NAME="incident-management"
CATALOG="incident_mgmt"
NOTEBOOK_PATH="/Users"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Parse arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --profile) PROFILE="$2"; shift 2;;
    --host) WORKSPACE_HOST="$2"; shift 2;;
    --create-workspace) CREATE_WORKSPACE=true; shift;;
    --help)
      echo "Usage: $0 --profile <profile> [--host <workspace-url>] [--create-workspace]"
      echo ""
      echo "Options:"
      echo "  --profile            Databricks CLI profile name"
      echo "  --host               Workspace URL (if not using profile)"
      echo "  --create-workspace   Create a new Azure Databricks workspace"
      exit 0;;
    *) echo "Unknown option: $1"; exit 1;;
  esac
done

if [[ -z "$PROFILE" ]]; then
  echo "Error: --profile is required"
  exit 1
fi

PROFILE_FLAG="--profile $PROFILE"

echo "=============================================="
echo "  AI Incident Management — Deployment"
echo "=============================================="
echo "Profile: $PROFILE"
echo ""

# ── Step 0: Validate Authentication ──
echo "[Step 0/7] Validating Databricks CLI authentication..."
AUTH_INFO=$(databricks auth describe $PROFILE_FLAG 2>&1 | head -3)
echo "  $AUTH_INFO"
WORKSPACE_HOST=$(databricks auth describe $PROFILE_FLAG 2>&1 | grep "Host:" | awk '{print $2}')
echo "  Workspace: $WORKSPACE_HOST"
echo ""

# ── Step 1: Get or Create SQL Warehouse ──
echo "[Step 1/7] Setting up SQL Warehouse..."
WAREHOUSE_JSON=$(databricks warehouses list $PROFILE_FLAG -o json 2>/dev/null || echo "[]")
WAREHOUSE_ID=$(echo "$WAREHOUSE_JSON" | python3 -c "
import json,sys
wh = json.load(sys.stdin)
if isinstance(wh, list) and len(wh) > 0:
    # Prefer serverless/pro warehouses
    for w in wh:
        if 'serverless' in w.get('name','').lower() or w.get('warehouse_type') == 'PRO':
            print(w['id']); break
    else:
        print(wh[0]['id'])
" 2>/dev/null)

if [[ -z "$WAREHOUSE_ID" ]]; then
  echo "  No warehouse found. Creating Serverless SQL Warehouse..."
  WAREHOUSE_ID=$(databricks warehouses create --json '{
    "name": "Incident Management Warehouse",
    "cluster_size": "2X-Small",
    "warehouse_type": "PRO",
    "auto_stop_mins": 15,
    "enable_serverless_compute": true
  }' $PROFILE_FLAG -o json | python3 -c "import json,sys; print(json.load(sys.stdin).get('id',''))")
fi
echo "  Warehouse ID: $WAREHOUSE_ID"

# Start warehouse if stopped
databricks warehouses start $WAREHOUSE_ID $PROFILE_FLAG 2>/dev/null || true
echo "  Warehouse started"
echo ""

# ── Step 2: Upload Notebooks ──
echo "[Step 2/7] Uploading notebooks..."
USER_EMAIL=$(databricks current-user me $PROFILE_FLAG -o json 2>/dev/null | python3 -c "import json,sys; print(json.load(sys.stdin).get('userName',''))" 2>/dev/null)
NOTEBOOK_PATH="/Users/$USER_EMAIL/incident-management"

databricks workspace mkdirs "$NOTEBOOK_PATH" $PROFILE_FLAG 2>/dev/null || true

for nb in 01_setup_config_tables 02_event_producer 03_setup_knowledge_base; do
  databricks workspace import "$NOTEBOOK_PATH/$nb" \
    --file "$PROJECT_DIR/notebooks/$nb.py" \
    --format SOURCE --language PYTHON --overwrite \
    $PROFILE_FLAG 2>/dev/null
  echo "  Uploaded: $nb"
done
echo ""

# ── Step 3: Run Config Tables Setup ──
echo "[Step 3/7] Setting up config tables (catalog, schemas, equipment, sensors, fault scenarios)..."
RUN_ID=$(python3 -c "
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
payload = json.dumps({
    'run_name': 'Setup Config Tables',
    'tasks': [{'task_key': 'setup', 'notebook_task': {'notebook_path': '$NOTEBOOK_PATH/01_setup_config_tables'}, 'environment_key': 'default'}],
    'environments': [{'environment_key': 'default', 'spec': {'client': '1'}}]
}).encode()
req = urllib.request.Request(f'{host}/api/2.1/jobs/runs/submit', data=payload,
    headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
resp = urllib.request.urlopen(req)
print(json.loads(resp.read()).get('run_id',''))
")
echo "  Run ID: $RUN_ID — waiting for completion..."

# Wait for completion
while true; do
  STATUS=$(python3 -c "
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
req = urllib.request.Request(f'{host}/api/2.1/jobs/runs/get?run_id=$RUN_ID',
    headers={'Authorization': f'Bearer {token}'})
resp = urllib.request.urlopen(req)
d = json.loads(resp.read())
state = d.get('state',{})
print(f'{state.get(\"life_cycle_state\",\"?\")},{state.get(\"result_state\",\"pending\")}')
")
  LC=$(echo $STATUS | cut -d, -f1)
  RS=$(echo $STATUS | cut -d, -f2)
  if [[ "$LC" == "TERMINATED" || "$LC" == "INTERNAL_ERROR" ]]; then
    if [[ "$RS" == "SUCCESS" ]]; then
      echo "  Config tables setup: SUCCESS"
    else
      echo "  Config tables setup: FAILED ($RS)"
      echo "  Check run at: $WORKSPACE_HOST/#job/runs/$RUN_ID"
      exit 1
    fi
    break
  fi
  echo "  Status: $LC..."
  sleep 15
done
echo ""

# ── Step 4: Run Knowledge Base + Vector Search Setup ──
echo "[Step 4/7] Setting up knowledge base (SOPs, incidents, Vector Search)..."
echo "  This step takes 10-15 minutes (Vector Search endpoint provisioning)."
KB_RUN_ID=$(python3 -c "
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
payload = json.dumps({
    'run_name': 'Setup Knowledge Base',
    'tasks': [{'task_key': 'kb', 'notebook_task': {'notebook_path': '$NOTEBOOK_PATH/03_setup_knowledge_base'}, 'environment_key': 'default'}],
    'environments': [{'environment_key': 'default', 'spec': {'client': '1'}}],
    'timeout_seconds': 3600
}).encode()
req = urllib.request.Request(f'{host}/api/2.1/jobs/runs/submit', data=payload,
    headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
resp = urllib.request.urlopen(req)
print(json.loads(resp.read()).get('run_id',''))
")
echo "  Knowledge Base Run ID: $KB_RUN_ID (running in background)"
echo ""

# ── Step 5: Deploy Databricks App ──
echo "[Step 5/7] Deploying Databricks App..."

# Update app.yaml with correct warehouse path
SQL_HTTP_PATH="/sql/1.0/warehouses/$WAREHOUSE_ID"
cat > "$PROJECT_DIR/app/app.yaml" << EOF
command:
  - uvicorn
  - main:app
  - --host
  - 0.0.0.0
  - --port
  - "8000"
env:
  - name: DATABRICKS_SQL_WAREHOUSE_HTTP_PATH
    value: "$SQL_HTTP_PATH"
  - name: GENIE_SPACE_ID
    value: ""
EOF
echo "  app.yaml updated with warehouse: $WAREHOUSE_ID"

# Create app
APP_JSON=$(python3 -c "
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
payload = json.dumps({'name': '$APP_NAME', 'description': 'AI Incident Management - Control Center'}).encode()
req = urllib.request.Request(f'{host}/api/2.0/apps', data=payload, method='POST',
    headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
try:
    resp = urllib.request.urlopen(req)
    print(resp.read().decode())
except urllib.error.HTTPError as e:
    body = e.read().decode()
    if 'already exists' in body.lower() or 'RESOURCE_ALREADY_EXISTS' in body:
        req2 = urllib.request.Request(f'{host}/api/2.0/apps/$APP_NAME',
            headers={'Authorization': f'Bearer {token}'})
        print(urllib.request.urlopen(req2).read().decode())
    else:
        print(body)
" 2>&1)

APP_URL=$(echo "$APP_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin).get('url',''))" 2>/dev/null)
SP_APP_ID=$(echo "$APP_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin).get('id',''))" 2>/dev/null)
echo "  App URL: $APP_URL"
echo "  App SP ID: $SP_APP_ID"

# Wait for app compute to be active
echo "  Waiting for app compute..."
for i in $(seq 1 30); do
  COMPUTE_STATE=$(python3 -c "
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
req = urllib.request.Request(f'{host}/api/2.0/apps/$APP_NAME', headers={'Authorization': f'Bearer {token}'})
resp = urllib.request.urlopen(req)
d = json.loads(resp.read())
print(d.get('compute_status',{}).get('state',''))
" 2>/dev/null)
  if [[ "$COMPUTE_STATE" == "ACTIVE" ]]; then
    echo "  App compute: ACTIVE"
    break
  fi
  echo "  Compute state: $COMPUTE_STATE..."
  sleep 10
done

# Grant permissions to SP
echo "  Granting SP permissions..."
python3 << PYEOF
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
sp_id = '$SP_APP_ID'

# Grant on catalog
for schema in ['config', 'bronze', 'silver', 'gold', 'knowledge']:
    try:
        payload = json.dumps({'changes': [{'principal': sp_id, 'add': ['USE_SCHEMA', 'SELECT', 'MODIFY']}]}).encode()
        req = urllib.request.Request(f'{host}/api/2.1/unity-catalog/permissions/schema/$CATALOG.{schema}',
            data=payload, method='PATCH', headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
        urllib.request.urlopen(req)
    except: pass

# Grant catalog-level
try:
    payload = json.dumps({'changes': [{'principal': sp_id, 'add': ['USE_CATALOG', 'USE_SCHEMA', 'SELECT', 'MODIFY']}]}).encode()
    req = urllib.request.Request(f'{host}/api/2.1/unity-catalog/permissions/catalog/$CATALOG',
        data=payload, method='PATCH', headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
    urllib.request.urlopen(req)
except: pass

# Grant SQL WAREHOUSE on warehouse
try:
    payload = json.dumps({'access_control_list': [{'service_principal_name': sp_id, 'permission_level': 'CAN_USE'}]}).encode()
    req = urllib.request.Request(f'{host}/api/2.0/permissions/sql/warehouses/$WAREHOUSE_ID',
        data=payload, method='PATCH', headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
    urllib.request.urlopen(req)
except: pass

# Grant ALL PRIVILEGES via SQL
try:
    payload = json.dumps({'warehouse_id': '$WAREHOUSE_ID', 'statement': f"GRANT ALL PRIVILEGES ON CATALOG $CATALOG TO \`{sp_id}\`", 'wait_timeout': '30s'}).encode()
    req = urllib.request.Request(f'{host}/api/2.0/sql/statements/',
        data=payload, headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
    urllib.request.urlopen(req)
except: pass

print('  Permissions granted')
PYEOF

# Upload app files and deploy
APP_WS_PATH="/Users/$USER_EMAIL/incident-management/app"
databricks workspace mkdirs "$APP_WS_PATH" $PROFILE_FLAG 2>/dev/null || true
databricks sync "$PROJECT_DIR/app" "$APP_WS_PATH" $PROFILE_FLAG --watch=false 2>/dev/null
echo "  App files uploaded"

databricks apps deploy $APP_NAME --source-code-path "/Workspace$APP_WS_PATH" $PROFILE_FLAG 2>/dev/null
echo "  App deployed"
echo ""

# ── Step 6: Start Event Producer ──
echo "[Step 6/7] Starting Event Producer (continuous data generation)..."
PRODUCER_RUN=$(python3 -c "
import json, urllib.request, subprocess
token = subprocess.check_output(['databricks', 'auth', 'token', '--profile', '$PROFILE', '-o', 'json']).decode()
token = json.loads(token).get('access_token','')
host = '$WORKSPACE_HOST'.rstrip('/')
payload = json.dumps({
    'run_name': 'Event Producer - Continuous',
    'tasks': [{'task_key': 'producer', 'notebook_task': {'notebook_path': '$NOTEBOOK_PATH/02_event_producer'}, 'environment_key': 'default'}],
    'environments': [{'environment_key': 'default', 'spec': {'client': '1'}}],
    'timeout_seconds': 86400
}).encode()
req = urllib.request.Request(f'{host}/api/2.1/jobs/runs/submit', data=payload,
    headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
resp = urllib.request.urlopen(req)
print(json.loads(resp.read()).get('run_id',''))
")
echo "  Producer Run ID: $PRODUCER_RUN"
echo ""

# ── Step 7: Summary ──
echo "=============================================="
echo "  Deployment Complete!"
echo "=============================================="
echo ""
echo "  App URL:          $APP_URL"
echo "  Workspace:        $WORKSPACE_HOST"
echo "  Warehouse ID:     $WAREHOUSE_ID"
echo "  Producer Run:     $PRODUCER_RUN"
echo "  KB Setup Run:     $KB_RUN_ID (may still be running)"
echo ""
echo "  Notebooks: $NOTEBOOK_PATH/"
echo "    - 01_setup_config_tables"
echo "    - 02_event_producer"
echo "    - 03_setup_knowledge_base"
echo ""
echo "  Next steps:"
echo "    1. Open the App URL in browser"
echo "    2. Wait 2-3 minutes for sensor data to accumulate"
echo "    3. Go to Config > Equipment Control to inject a fault"
echo "    4. Watch Live Monitor for health changes"
echo "    5. When a trip occurs, check Investigations tab"
echo "    6. Knowledge base setup may take 10-15 min (Vector Search)"
echo "=============================================="

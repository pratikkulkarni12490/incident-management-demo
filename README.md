# AI Incident Management for Oil & Gas

Real-time equipment monitoring, anomaly detection, and AI-powered incident investigation for refinery operations. Built on Databricks.

## Architecture

```
IP21/OPC-UA Sensors ──→ Event Producer (Notebook)
                              │
                              ▼
                     Delta Lake (Bronze)
                         │        │
                    Anomaly    Trip Detection
                    Detection   (threshold breach)
                         │        │
                         ▼        ▼
                    Silver Layer (anomaly_events, trip_events)
                                  │
                         ┌────────┴────────┐
                         ▼                 ▼
                  Databricks App     AI Investigation Agent
                  (Live Monitor)      (RAG + LLM Report)
                         │                 │
                         ▼                 ▼
                   Genie Space      PDF Report + Notification
                 (NL Queries)
```

## What's Included

| Component | Description |
|-----------|-------------|
| **Event Producer** | Continuous sensor data generator (10s interval) with configurable fault injection |
| **Config Tables** | Equipment, sensors, thresholds, fault scenarios — all editable at runtime |
| **Live Monitor** | Real-time sensor health with color-coded charts, equipment health scores |
| **Ask Genie** | Natural language queries over all operational data |
| **AI Investigation** | Auto-triggered on equipment trips — RAG over SOPs + past incidents, generates full report |
| **Knowledge Base** | 10 SOPs + 6 historical incidents indexed in Vector Search |

## Quick Start

### Prerequisites

- Databricks workspace with Unity Catalog
- Databricks CLI authenticated (`databricks auth login`)
- Serverless compute enabled

### Deploy

```bash
# One command deploys everything
./scripts/deploy.sh --profile <your-databricks-profile>
```

This will:
1. Create SQL Warehouse (if needed)
2. Upload notebooks
3. Create catalog, schemas, config tables, and sample data
4. Set up knowledge base with Vector Search
5. Deploy the Databricks App
6. Start the event producer

### Teardown

```bash
./scripts/teardown.sh --profile <your-databricks-profile>
```

## Demo Flow

1. **Open the App** — Live Monitor shows all 6 equipment with sensor health
2. **Observe** — Chart shows real-time sensor trend with green line (all normal)
3. **Inject Fault** — Config > Equipment Control > Select fault > Inject
4. **Watch** — Chart transitions green → amber → red as sensors breach thresholds
5. **Trip** — Equipment auto-trips, investigation triggers automatically
6. **Review** — Investigations tab shows AI-generated report with root cause, SOPs, past incidents
7. **Ask Genie** — Query data in natural language ("Which equipment needs attention?")

## Equipment & Fault Scenarios

| Equipment | ID | Faults Available | Trip Time |
|-----------|----|------------------|-----------|
| CDU1 Fired Heater | F-101 | high_temp, pressure_surge, flame_out | 5-10 min |
| Naphtha-Crude Exchanger | E-201 | fouling | 10 min |
| Ethylene Cracker Compressor | C-301 | bearing_degradation, surge | 5-10 min |
| Crude Charge Pump | P-401 | seal_leak, cavitation | 7-8 min |
| Reflux Drum | V-501 | overpressure, high_level | 7-8 min |
| Crude Storage Tank | T-601 | (monitoring only) | — |

## Project Structure

```
├── app/
│   ├── app.yaml           # Databricks App configuration
│   ├── main.py            # FastAPI backend (APIs, Genie, AI Investigation)
│   ├── index.html         # Frontend (Live Monitor, Genie Chat, Investigations)
│   └── requirements.txt   # Python dependencies
├── notebooks/
│   ├── 01_setup_config_tables.py    # Creates catalog, equipment, sensors, fault configs
│   ├── 02_event_producer.py         # Continuous sensor data generator
│   └── 03_setup_knowledge_base.py   # SOPs, incidents, Vector Search index
├── scripts/
│   ├── deploy.sh          # End-to-end deployment automation
│   └── teardown.sh        # Clean up all resources
└── README.md
```

## Databricks Features Used

- **Delta Lake** — Bronze/Silver/Gold data layers
- **Unity Catalog** — Governed data access
- **Serverless Compute** — Notebooks and SQL Warehouse
- **Databricks Apps** — Custom web application
- **Vector Search** — Semantic search over SOPs and incidents
- **Foundation Models** — AI report generation (Meta Llama 3.3 70B)
- **Genie** — Natural language data queries
- **AI/BI** — Genie space with instructions, joins, SQL examples

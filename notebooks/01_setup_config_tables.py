# Databricks notebook source
# MAGIC %md
# MAGIC # Setup — Config Tables for Incident Management Demo
# MAGIC Creates catalog, schema, and config tables with sample refinery equipment and sensors.

# COMMAND ----------

catalog = "incident_mgmt"
schema = "config"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")

print(f"✅ Catalog and schemas created: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Equipment Config

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.equipment")
spark.sql(f"""
CREATE TABLE {catalog}.{schema}.equipment (
  equipment_id STRING,
  equipment_name STRING,
  equipment_type STRING,
  unit STRING,
  criticality STRING,
  status STRING,
  inject_fault BOOLEAN,
  fault_type STRING,
  fault_start_time TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {catalog}.{schema}.equipment VALUES
  ('F-101', 'CDU1 Fired Heater',        'Furnace',      'CDU1', 'A', 'NORMAL', false, null, null),
  ('E-201', 'Naphtha-Crude Exchanger',   'HeatExchanger','CDU1', 'B', 'NORMAL', false, null, null),
  ('C-301', 'Ethylene Cracker Compressor','Compressor',  'CRACKER', 'A', 'NORMAL', false, null, null),
  ('P-401', 'Crude Charge Pump A',       'Pump',         'CDU1', 'B', 'NORMAL', false, null, null),
  ('V-501', 'Atmospheric Column Reflux Drum', 'Vessel',  'CDU1', 'B', 'NORMAL', false, null, null),
  ('T-601', 'Crude Storage Tank 301',    'Tank',         'TANK_FARM', 'C', 'NORMAL', false, null, null)
""")

display(spark.sql(f"SELECT * FROM {catalog}.{schema}.equipment"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Sensor Config

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.sensors")
spark.sql(f"""
CREATE TABLE {catalog}.{schema}.sensors (
  sensor_id STRING,
  equipment_id STRING,
  sensor_name STRING,
  sensor_type STRING,
  unit_of_measure STRING,
  normal_min DOUBLE,
  normal_max DOUBLE,
  alarm_low DOUBLE,
  alarm_high DOUBLE,
  trip_low DOUBLE,
  trip_high DOUBLE,
  anomaly_window_min INT,
  noise_pct DOUBLE
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {catalog}.{schema}.sensors VALUES
  -- F-101 Furnace sensors
  ('TI-1042', 'F-101', 'Tube Skin Temp Pass 3',   'temperature', '°C',   820, 860, 800, 880, null, 892, 5, 0.5),
  ('TI-1043', 'F-101', 'Tube Skin Temp Pass 4',   'temperature', '°C',   815, 855, 795, 875, null, 890, 5, 0.5),
  ('PI-1041', 'F-101', 'Fuel Gas Pressure',        'pressure',    'barg', 1.8, 2.2, 1.5, 2.8, 1.2, 3.2, 5, 0.3),
  ('FI-1041', 'F-101', 'Fuel Gas Flow',            'flow',        'Nm3/h',4500, 5500, 3500, 6500, null, null, 10, 0.8),
  ('AI-1042', 'F-101', 'Flue Gas O2',              'composition', '%',    2.0, 3.5, 1.5, 5.0, null, null, 10, 0.3),
  ('TI-1044', 'F-101', 'Stack Temperature',        'temperature', '°C',   280, 320, 250, 380, null, 400, 10, 0.5),

  -- E-201 Heat Exchanger sensors
  ('TI-2011', 'E-201', 'Shell Inlet Temp',         'temperature', '°C',   180, 200, 150, 220, null, null, 10, 0.3),
  ('TI-2012', 'E-201', 'Shell Outlet Temp',        'temperature', '°C',   120, 140, 100, 160, null, null, 10, 0.3),
  ('TI-2013', 'E-201', 'Tube Inlet Temp',          'temperature', '°C',   25,  35,  15,  50,  null, null, 10, 0.3),
  ('TI-2014', 'E-201', 'Tube Outlet Temp',         'temperature', '°C',   85,  105, 70,  120, null, null, 10, 0.3),
  ('PDI-2011','E-201', 'Pressure Drop',            'pressure',    'bar',  0.3, 0.8, 0.1, 1.5, null, 2.0, 10, 0.5),
  ('TI-2015', 'E-201', 'Approach Temperature',     'temperature', '°C',   8,   15,  5,   22,  null, 30,  5, 0.3),

  -- C-301 Compressor sensors
  ('VI-3011', 'C-301', 'Vibration DE Bearing',     'vibration',   'mm/s', 1.5, 3.5, 0.5, 7.0, null, 11.0, 5, 1.0),
  ('VI-3012', 'C-301', 'Vibration NDE Bearing',    'vibration',   'mm/s', 1.2, 3.0, 0.5, 6.5, null, 10.0, 5, 1.0),
  ('TI-3011', 'C-301', 'Bearing Temp DE',          'temperature', '°C',   55,  75,  40,  95,  null, 110, 5, 0.3),
  ('TI-3012', 'C-301', 'Bearing Temp NDE',         'temperature', '°C',   52,  72,  40,  92,  null, 105, 5, 0.3),
  ('PI-3011', 'C-301', 'Suction Pressure',         'pressure',    'barg', 1.5, 2.5, 1.0, 3.0, 0.8, 3.5, 5, 0.3),
  ('PI-3012', 'C-301', 'Discharge Pressure',       'pressure',    'barg', 32,  38,  28,  42,  25,  45,  5, 0.3),
  ('XI-3011', 'C-301', 'Oil Debris Count',         'particulate', 'ppm',  10,  30,  5,   60,  null, 80,  10, 2.0),
  ('SI-3011', 'C-301', 'Shaft Speed',              'speed',       'RPM',  9800,10200,9500,10500,9000,10800,5, 0.2),

  -- P-401 Pump sensors
  ('PI-4011', 'P-401', 'Discharge Pressure',       'pressure',    'barg', 12,  16,  10,  20,  8,   22,  5, 0.5),
  ('FI-4011', 'P-401', 'Flow Rate',                'flow',        'm3/h', 180, 220, 150, 260, null, null, 10, 1.0),
  ('VI-4011', 'P-401', 'Vibration',                'vibration',   'mm/s', 1.0, 3.0, 0.5, 5.5, null, 8.0, 5, 0.8),
  ('TI-4011', 'P-401', 'Bearing Temperature',      'temperature', '°C',   45,  65,  35,  85,  null, 100, 5, 0.3),
  ('PI-4012', 'P-401', 'Seal Pressure',            'pressure',    'barg', 2.0, 3.0, 1.5, 4.0, 1.0, 5.0, 5, 0.3),

  -- V-501 Vessel sensors
  ('LI-5011', 'V-501', 'Level',                    'level',       '%',    40,  60,  20,  80,  10,  90,  5, 0.5),
  ('PI-5011', 'V-501', 'Pressure',                 'pressure',    'barg', 1.0, 1.8, 0.5, 2.5, 0.3, 3.0, 5, 0.3),
  ('TI-5011', 'V-501', 'Temperature',              'temperature', '°C',   90,  110, 75,  130, null, 150, 10, 0.3),

  -- T-601 Tank sensors
  ('LI-6011', 'T-601', 'Tank Level',               'level',       '%',    30,  80,  15,  90,  10,  95,  10, 0.2),
  ('TI-6011', 'T-601', 'Product Temperature',      'temperature', '°C',   28,  38,  20,  50,  null, 60,  10, 0.3)
""")

display(spark.sql(f"SELECT * FROM {catalog}.{schema}.sensors ORDER BY equipment_id, sensor_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fault Scenarios Config

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.fault_scenarios")
spark.sql(f"""
CREATE TABLE {catalog}.{schema}.fault_scenarios (
  fault_type STRING,
  equipment_id STRING,
  description STRING,
  affected_sensors STRING,
  ramp_rate_per_min STRING,
  correlated_effects STRING,
  duration_min INT,
  severity STRING
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {catalog}.{schema}.fault_scenarios VALUES
  -- Furnace faults
  ('high_temp', 'F-101',
   'Progressive coking causes tube skin temperature rise due to reduced heat transfer',
   'TI-1042,TI-1043',
   '{{"TI-1042": 2.5, "TI-1043": 2.0}}',
   '{{"AI-1042": -0.08, "FI-1041": -0.005, "PI-1041": 0.02, "TI-1044": 1.5}}',
   30, 'HIGH'),

  ('pressure_surge', 'F-101',
   'Upstream fuel gas pressure regulator PCV-1041 drifts, causing rich combustion',
   'PI-1041',
   '{{"PI-1041": 0.03}}',
   '{{"TI-1042": 1.0, "TI-1043": 0.8, "AI-1042": -0.05, "TI-1044": 0.8}}',
   20, 'MEDIUM'),

  ('flame_out', 'F-101',
   'Sudden fuel gas supply interruption causes flameout — risk of unburnt gas accumulation',
   'FI-1041',
   '{{"FI-1041": -150}}',
   '{{"TI-1042": -15, "TI-1043": -15, "AI-1042": 0.5, "TI-1044": -10}}',
   5, 'CRITICAL'),

  -- Heat Exchanger faults
  ('fouling', 'E-201',
   'Gradual fouling reduces heat transfer, approach temperature increases over hours/days',
   'TI-2015,PDI-2011',
   '{{"TI-2015": 0.1, "PDI-2011": 0.005}}',
   '{{"TI-2012": -0.05, "TI-2014": -0.08}}',
   120, 'LOW'),

  -- Compressor faults
  ('bearing_degradation', 'C-301',
   'DE bearing inner race spalling — vibration, temperature, and oil debris trending up together',
   'VI-3011,TI-3011,XI-3011',
   '{{"VI-3011": 0.08, "TI-3011": 0.15, "XI-3011": 0.5}}',
   '{{"VI-3012": 0.02, "TI-3012": 0.05}}',
   60, 'HIGH'),

  ('surge', 'C-301',
   'Compressor approaches surge line — rapid vibration increase with discharge pressure oscillation',
   'VI-3011,VI-3012,PI-3012',
   '{{"VI-3011": 0.5, "VI-3012": 0.4, "PI-3012": -0.3}}',
   '{{"PI-3011": 0.1, "SI-3011": -5}}',
   10, 'CRITICAL'),

  -- Pump faults
  ('seal_leak', 'P-401',
   'Mechanical seal degradation — seal pressure dropping, vibration increasing',
   'PI-4012,VI-4011',
   '{{"PI-4012": -0.03, "VI-4011": 0.05}}',
   '{{"FI-4011": -0.5, "TI-4011": 0.1}}',
   45, 'MEDIUM'),

  ('cavitation', 'P-401',
   'Low suction conditions causing cavitation — erratic flow and vibration spikes',
   'FI-4011,VI-4011',
   '{{"FI-4011": -2.0, "VI-4011": 0.15}}',
   '{{"PI-4011": -0.1}}',
   15, 'HIGH'),

  -- Vessel faults
  ('overpressure', 'V-501',
   'Blocked outlet or excessive heat input causing pressure buildup',
   'PI-5011,TI-5011',
   '{{"PI-5011": 0.05, "TI-5011": 0.8}}',
   '{{"LI-5011": 0.3}}',
   20, 'CRITICAL'),

  ('high_level', 'V-501',
   'Level control valve stuck — level rising toward high-high trip',
   'LI-5011',
   '{{"LI-5011": 0.8}}',
   '{{"PI-5011": 0.01}}',
   15, 'HIGH')
""")

display(spark.sql(f"SELECT * FROM {catalog}.{schema}.fault_scenarios ORDER BY equipment_id, fault_type"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create Output Tables

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {catalog}.bronze.sensor_data")
spark.sql(f"""
CREATE TABLE {catalog}.bronze.sensor_data (
  timestamp TIMESTAMP,
  sensor_id STRING,
  equipment_id STRING,
  sensor_name STRING,
  value DOUBLE,
  unit_of_measure STRING,
  quality STRING
) USING DELTA
PARTITIONED BY (equipment_id)
""")

spark.sql(f"DROP TABLE IF EXISTS {catalog}.silver.anomaly_events")
spark.sql(f"""
CREATE TABLE {catalog}.silver.anomaly_events (
  event_id STRING,
  detected_at TIMESTAMP,
  sensor_id STRING,
  equipment_id STRING,
  equipment_name STRING,
  sensor_name STRING,
  breach_type STRING,
  breach_value DOUBLE,
  threshold DOUBLE,
  duration_sec INT,
  severity STRING
) USING DELTA
""")

spark.sql(f"DROP TABLE IF EXISTS {catalog}.silver.trip_events")
spark.sql(f"""
CREATE TABLE {catalog}.silver.trip_events (
  event_id STRING,
  tripped_at TIMESTAMP,
  equipment_id STRING,
  equipment_name STRING,
  trigger_sensor STRING,
  trigger_sensor_name STRING,
  value DOUBLE,
  trip_limit DOUBLE,
  breach_type STRING
) USING DELTA
""")

print("✅ All output tables created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC **Config tables** (edit these to control the producer):
# MAGIC - `incident_mgmt.config.equipment` — flip `inject_fault` to trigger faults
# MAGIC - `incident_mgmt.config.sensors` — adjust thresholds and anomaly windows
# MAGIC - `incident_mgmt.config.fault_scenarios` — define fault behavior
# MAGIC
# MAGIC **Output tables** (producer writes here):
# MAGIC - `incident_mgmt.bronze.sensor_data` — raw sensor readings
# MAGIC - `incident_mgmt.silver.anomaly_events` — detected anomalies
# MAGIC - `incident_mgmt.silver.trip_events` — equipment trips
# MAGIC
# MAGIC **To trigger a fault:**
# MAGIC ```sql
# MAGIC UPDATE incident_mgmt.config.equipment
# MAGIC SET inject_fault = true, fault_type = 'high_temp'
# MAGIC WHERE equipment_id = 'F-101'
# MAGIC ```

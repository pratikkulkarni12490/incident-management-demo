# Databricks notebook source
# MAGIC %md
# MAGIC # Event Producer — Continuous Sensor Data Generator
# MAGIC
# MAGIC Reads config tables and generates realistic refinery sensor data.
# MAGIC - **Normal mode:** readings within normal_min/max + noise
# MAGIC - **Fault mode:** ramps affected sensors toward alarm/trip limits with correlated effects
# MAGIC - **Anomaly detection:** flags when readings breach thresholds for configured window
# MAGIC
# MAGIC **Run this notebook continuously.** Stop it to stop data generation.

# COMMAND ----------

import time, json, random, uuid
from datetime import datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import *

catalog = "incident_mgmt"
TICK_INTERVAL_SEC = 10  # Generate readings every 10 seconds
BATCH_SIZE = 1          # Write every tick for real-time feel

print(f"🏭 Event Producer starting...")
print(f"   Catalog: {catalog}")
print(f"   Tick interval: {TICK_INTERVAL_SEC}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Functions

# COMMAND ----------

def load_configs():
    """Reload configs from Delta tables (picks up live changes)."""
    equipment = {row.equipment_id: row.asDict() for row in
                 spark.table(f"{catalog}.config.equipment").collect()}
    sensors = {}
    for row in spark.table(f"{catalog}.config.sensors").collect():
        d = row.asDict()
        sensors[d["sensor_id"]] = d
    fault_scenarios = {}
    for row in spark.table(f"{catalog}.config.fault_scenarios").collect():
        d = row.asDict()
        key = (d["equipment_id"], d["fault_type"])
        fault_scenarios[key] = d
    return equipment, sensors, fault_scenarios


def generate_normal_value(sensor_cfg):
    """Generate a reading within normal operating range + noise."""
    mid = (sensor_cfg["normal_min"] + sensor_cfg["normal_max"]) / 2
    spread = (sensor_cfg["normal_max"] - sensor_cfg["normal_min"]) / 2
    noise = sensor_cfg.get("noise_pct", 0.5) / 100
    value = mid + random.uniform(-spread, spread) * 0.7
    value *= (1 + random.uniform(-noise, noise))
    return round(value, 2)


def apply_fault_effect(sensor_id, current_value, sensor_cfg, fault_cfg, elapsed_min):
    """Apply fault ramp or correlated effect to a sensor value."""
    # Check if this sensor is directly affected
    ramp_rates = json.loads(fault_cfg.get("ramp_rate_per_min", "{}"))
    if sensor_id in ramp_rates:
        rate = ramp_rates[sensor_id]
        delta = rate * elapsed_min
        return round(current_value + delta, 2)

    # Check if this sensor has a correlated effect
    correlated = json.loads(fault_cfg.get("correlated_effects", "{}"))
    if sensor_id in correlated:
        effect = correlated[sensor_id]
        # Effect is per-minute multiplier on current value
        if abs(effect) < 1:
            delta = current_value * effect * elapsed_min
        else:
            delta = effect * elapsed_min
        return round(current_value + delta, 2)

    return current_value


def check_anomaly(sensor_id, equipment_id, value, sensor_cfg, reading_history, timestamp):
    """Check if a sensor has breached alarm thresholds for the configured window."""
    anomaly = None
    alarm_high = sensor_cfg.get("alarm_high")
    alarm_low = sensor_cfg.get("alarm_low")
    window_min = sensor_cfg.get("anomaly_window_min", 5)
    window_sec = window_min * 60

    # Add current reading to history
    key = sensor_id
    if key not in reading_history:
        reading_history[key] = []
    reading_history[key].append((timestamp, value))

    # Trim old readings
    cutoff = timestamp - timedelta(seconds=window_sec * 2)
    reading_history[key] = [(t, v) for t, v in reading_history[key] if t > cutoff]

    # Check if ALL readings in the window breach threshold
    window_start = timestamp - timedelta(seconds=window_sec)
    window_readings = [(t, v) for t, v in reading_history[key] if t >= window_start]

    if len(window_readings) >= max(1, window_sec // TICK_INTERVAL_SEC // 2):
        if alarm_high and all(v > alarm_high for _, v in window_readings):
            anomaly = {
                "breach_type": "HIGH_ALARM",
                "breach_value": value,
                "threshold": alarm_high,
                "duration_sec": int((timestamp - window_readings[0][0]).total_seconds()),
                "severity": "HIGH" if value > alarm_high * 1.05 else "MEDIUM"
            }
        elif alarm_low and all(v < alarm_low for _, v in window_readings):
            anomaly = {
                "breach_type": "LOW_ALARM",
                "breach_value": value,
                "threshold": alarm_low,
                "duration_sec": int((timestamp - window_readings[0][0]).total_seconds()),
                "severity": "HIGH" if value < alarm_low * 0.95 else "MEDIUM"
            }

    return anomaly


def check_trip(sensor_id, value, sensor_cfg):
    """Check if a sensor has crossed trip limits."""
    trip_high = sensor_cfg.get("trip_high")
    trip_low = sensor_cfg.get("trip_low")

    if trip_high and value >= trip_high:
        return {"breach_type": "TRIP_HIGH", "value": value, "trip_limit": trip_high}
    if trip_low and value <= trip_low:
        return {"breach_type": "TRIP_LOW", "value": value, "trip_limit": trip_low}
    return None

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Producer Loop

# COMMAND ----------

# State tracking
fault_start_times = {}      # equipment_id -> datetime when fault started
sensor_base_values = {}     # sensor_id -> base value at fault start
reading_history = {}        # sensor_id -> [(timestamp, value), ...]
config_reload_counter = 0
CONFIG_RELOAD_EVERY = 6     # Reload configs every 6 ticks (60 sec)
tick_count = 0

print("🟢 Producer running. Generating sensor data every 10 seconds.")
print("   To trigger a fault, run in SQL editor:")
print("   UPDATE incident_mgmt.config.equipment SET inject_fault=true, fault_type='high_temp' WHERE equipment_id='F-101'")
print("")

while True:
    try:
        now = datetime.utcnow()
        tick_count += 1

        # Reload configs periodically (picks up your live edits)
        if config_reload_counter % CONFIG_RELOAD_EVERY == 0:
            equipment, sensors, fault_scenarios = load_configs()
            if tick_count <= 1:
                print(f"   Loaded: {len(equipment)} equipment, {len(sensors)} sensors, {len(fault_scenarios)} fault scenarios")
        config_reload_counter += 1

        readings = []
        anomalies = []
        trips = []

        for sensor_id, sensor_cfg in sensors.items():
            equip_id = sensor_cfg["equipment_id"]
            equip = equipment.get(equip_id, {})

            # --- Generate reading ---
            if equip.get("inject_fault") and equip.get("fault_type"):
                fault_key = (equip_id, equip["fault_type"])
                fault_cfg = fault_scenarios.get(fault_key)

                if fault_cfg:
                    # Track fault start
                    if equip_id not in fault_start_times:
                        fault_start_times[equip_id] = now
                        # Capture base values for all sensors of this equipment
                        for sid, scfg in sensors.items():
                            if scfg["equipment_id"] == equip_id:
                                sensor_base_values[sid] = generate_normal_value(scfg)
                        print(f"   ⚠️  Fault '{equip['fault_type']}' STARTED on {equip_id} at {now.strftime('%H:%M:%S')}")

                    elapsed_min = (now - fault_start_times[equip_id]).total_seconds() / 60
                    base = sensor_base_values.get(sensor_id, generate_normal_value(sensor_cfg))
                    value = apply_fault_effect(sensor_id, base, sensor_cfg, fault_cfg, elapsed_min)
                    # Add some noise even during fault
                    noise = sensor_cfg.get("noise_pct", 0.5) / 100
                    value *= (1 + random.uniform(-noise/2, noise/2))
                    value = round(value, 2)
                else:
                    value = generate_normal_value(sensor_cfg)
            else:
                # Normal operation — clear fault state if it was previously active
                if equip_id in fault_start_times:
                    del fault_start_times[equip_id]
                    print(f"   ✅  Fault CLEARED on {equip_id} at {now.strftime('%H:%M:%S')}")
                value = generate_normal_value(sensor_cfg)

            readings.append((
                now, sensor_id, equip_id,
                sensor_cfg["sensor_name"], value,
                sensor_cfg["unit_of_measure"], "GOOD"
            ))

            # --- Check anomaly ---
            anomaly = check_anomaly(sensor_id, equip_id, value, sensor_cfg, reading_history, now)
            if anomaly:
                anomalies.append((
                    str(uuid.uuid4()), now, sensor_id, equip_id,
                    equip.get("equipment_name", ""),
                    sensor_cfg["sensor_name"],
                    anomaly["breach_type"], anomaly["breach_value"],
                    anomaly["threshold"], anomaly["duration_sec"],
                    anomaly["severity"]
                ))

            # --- Check trip ---
            trip = check_trip(sensor_id, value, sensor_cfg)
            if trip:
                trips.append((
                    str(uuid.uuid4()), now, equip_id,
                    equip.get("equipment_name", ""),
                    sensor_id, sensor_cfg["sensor_name"],
                    trip["value"], trip["trip_limit"],
                    trip["breach_type"]
                ))

        # --- Write sensor data ---
        sensor_schema = StructType([
            StructField("timestamp", TimestampType()),
            StructField("sensor_id", StringType()),
            StructField("equipment_id", StringType()),
            StructField("sensor_name", StringType()),
            StructField("value", DoubleType()),
            StructField("unit_of_measure", StringType()),
            StructField("quality", StringType()),
        ])
        df = spark.createDataFrame(readings, schema=sensor_schema)
        df.write.mode("append").saveAsTable(f"{catalog}.bronze.sensor_data")

        # --- Write anomalies ---
        if anomalies:
            anomaly_schema = StructType([
                StructField("event_id", StringType()),
                StructField("detected_at", TimestampType()),
                StructField("sensor_id", StringType()),
                StructField("equipment_id", StringType()),
                StructField("equipment_name", StringType()),
                StructField("sensor_name", StringType()),
                StructField("breach_type", StringType()),
                StructField("breach_value", DoubleType()),
                StructField("threshold", DoubleType()),
                StructField("duration_sec", IntegerType()),
                StructField("severity", StringType()),
            ])
            adf = spark.createDataFrame(anomalies, schema=anomaly_schema)
            adf.write.mode("append").saveAsTable(f"{catalog}.silver.anomaly_events")
            for a in anomalies:
                print(f"   🔴 ANOMALY: {a[5]} on {a[3]} — {a[6]} ({a[7]:.1f} vs limit {a[8]:.1f}) for {a[9]}s")

        # --- Write trips ---
        if trips:
            trip_schema = StructType([
                StructField("event_id", StringType()),
                StructField("tripped_at", TimestampType()),
                StructField("equipment_id", StringType()),
                StructField("equipment_name", StringType()),
                StructField("trigger_sensor", StringType()),
                StructField("trigger_sensor_name", StringType()),
                StructField("value", DoubleType()),
                StructField("trip_limit", DoubleType()),
                StructField("breach_type", StringType()),
            ])
            tdf = spark.createDataFrame(trips, schema=trip_schema)
            tdf.write.mode("append").saveAsTable(f"{catalog}.silver.trip_events")
            for t in trips:
                print(f"   🚨 TRIP: {t[3]} ({t[2]}) — {t[5]} hit {t[7]:.1f} (value: {t[6]:.1f})")

        # Status every 30 ticks (5 min)
        if tick_count % 30 == 0:
            faulting = [eid for eid, e in equipment.items() if e.get("inject_fault")]
            status = f"FAULTS ACTIVE: {faulting}" if faulting else "ALL NORMAL"
            row_count = spark.table(f"{catalog}.bronze.sensor_data").count()
            print(f"   📊 Tick {tick_count} | {now.strftime('%H:%M:%S')} | {len(readings)} sensors | {row_count} total rows | {status}")

        time.sleep(TICK_INTERVAL_SEC)

    except KeyboardInterrupt:
        print("\n🛑 Producer stopped by user")
        break
    except Exception as e:
        print(f"   ❌ Error: {e}")
        time.sleep(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick Check — Latest Data

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM incident_mgmt.bronze.sensor_data
# MAGIC ORDER BY timestamp DESC
# MAGIC LIMIT 30

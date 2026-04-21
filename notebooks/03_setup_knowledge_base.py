# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Knowledge Base — SOPs, Past Incidents, Vector Search
# MAGIC Production-grade documents for RAG-based incident investigation.

# COMMAND ----------

catalog = "incident_mgmt"
schema = "knowledge"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Standard Operating Procedures (SOPs)

# COMMAND ----------

sop_data = [
    # ── F-101 Furnace SOPs ──
    ("SOP-FH-001", "Furnace Startup and Normal Operation Procedure", "F-101", "Furnace",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-FH-001 | Rev: 04 | Effective: 01-Jan-2025
Title: CDU1 Fired Heater F-101 — Startup and Normal Operation
Equipment: F-101 CDU1 Fired Heater (Box Type, Natural Draft)
Classification: SAFETY CRITICAL | Review Cycle: Annual
Prepared by: Process Engineering | Approved by: Plant Manager CDU1

1. PURPOSE AND SCOPE
1.1 This procedure covers the safe startup, normal operation, and planned shutdown of Fired Heater F-101 in the Crude Distillation Unit 1 (CDU1).
1.2 Applicable to all operators, shift supervisors, and maintenance personnel involved in F-101 operations.
1.3 This SOP must be read in conjunction with: P&ID-CDU1-003 (F-101 Fuel System), P&ID-CDU1-004 (F-101 Process Side), and the Burner Management System (BMS) manual.

2. SAFETY PRECAUTIONS
2.1 PPE Requirements: Fire-resistant coveralls (FRC), safety helmet with face shield, safety shoes, H2S monitor (personal).
2.2 F-101 is classified as a HIGH HAZARD area. Hot work permit required for any maintenance within 15m radius.
2.3 Hydrogen sulfide (H2S) may be present in fuel gas. Ensure H2S detector is calibrated and worn at all times.
2.4 Maximum personnel allowed in firebox area during light-off: 3 (operator, supervisor, fire watch).
2.5 Emergency escape routes: North stairway to grade level, East ladder to pipe rack. Both routes must be unobstructed.
2.6 Fire extinguishers: Minimum 2x DCP (50 kg) and 1x CO2 positioned at firebox access points before startup.

3. INSTRUMENT AND CONTROL REFERENCE
3.1 Temperature Instruments:
    - TI-1042: Tube Skin Thermocouple, Pass 3 (Range: 0-1000°C, Type K)
    - TI-1043: Tube Skin Thermocouple, Pass 4 (Range: 0-1000°C, Type K)
    - TI-1044: Stack Temperature (Range: 0-500°C)
    - TAH-1042: High Temperature Alarm at 880°C
    - TAHH-1042: High-High Temperature Trip at 892°C (SIL-2 rated)
3.2 Pressure Instruments:
    - PI-1041: Fuel Gas Supply Pressure (Range: 0-5 barg)
    - PCV-1041: Fuel Gas Pressure Control Valve (fail-closed, air-to-open)
    - PAH-1041: High Pressure Alarm at 2.8 barg
    - PAL-1041: Low Pressure Alarm at 1.5 barg
3.3 Flow Instruments:
    - FI-1041: Fuel Gas Flow (Range: 0-10000 Nm3/h, orifice type)
    - FCV-1041: Fuel Gas Flow Control Valve
3.4 Combustion Analysis:
    - AI-1042: Flue Gas Oxygen Analyzer (Range: 0-21%, zirconia probe, located in convection section)
    - Target O2: 2.0-3.5% for optimal combustion efficiency
3.5 Safety Instrumented System (SIS):
    - UV Flame Scanner: Honeywell C7027A, one per burner (8 total)
    - SIF-1041: Furnace Emergency Shutdown, SIL-2 rated
    - XV-1041: Fuel Gas Emergency Isolation Valve (fail-closed, 3-second closure time)
    - XV-1042: Pilot Gas Emergency Isolation Valve (fail-closed)

4. PRE-STARTUP CHECKS (Minimum 4 hours before planned light-off)
4.1 Process Side Preparation:
    a) Confirm crude charge pump P-401 is available and tested
    b) Verify crude flow path from desalter through preheat train to F-101 inlet
    c) Confirm F-101 outlet to atmospheric column C-101 is open and unblocked
    d) Check all tube skin thermocouples (TI-1042, TI-1043) are reading ambient (±5°C of ambient)
    e) Verify no isolation blinds remain installed in F-101 process piping
    f) Confirm hydrostatic test certificate is valid (if after turnaround)

4.2 Fuel Gas System Preparation:
    a) Verify main fuel gas header pressure is stable at 3.5-4.0 barg
    b) Check fuel gas KO drum V-110 level is below 20% (drain if required)
    c) Confirm fuel gas filter DF-110 differential pressure is below 0.3 bar
    d) Verify PCV-1041 (pressure regulator) is calibrated — last calibration date must be within 12 months
    e) Test XV-1041 and XV-1042 — confirm full stroke closure in less than 3 seconds
    f) Confirm pilot gas pressure regulator is set to 0.3-0.5 barg
    g) Purge fuel gas piping with nitrogen if system has been opened for maintenance

4.3 Combustion Air System:
    a) Start FD (Forced Draft) fan if installed, or verify natural draft dampers are functional
    b) Confirm stack damper is fully OPEN (minimum 80% opening)
    c) Verify all burner registers are in the LIGHT-OFF position (partially closed for controlled air)
    d) Check air preheater (if installed) for tube leaks — compare inlet/outlet O2 readings

4.4 Safety System Verification:
    a) Test all UV flame scanners — must show FLAME OUT with no flame present
    b) Confirm BMS (Burner Management System) is in READY state — all permissives green
    c) Test TAH-1042 alarm — simulate high temperature input, verify alarm activates on DCS
    d) Test TAHH-1042 trip — simulate high-high input, verify XV-1041 and XV-1042 close
    e) Verify firewater deluge system for F-101 is pressurized and tested within last 6 months
    f) Confirm fire and gas detection system in F-101 area is operational

4.5 Completed Checklists:
    a) Pre-Startup Safety Review (PSSR) checklist — Form FH-001A — all items signed off
    b) Shift Supervisor authorization signature obtained
    c) Control room operator confirms all DCS displays are functional

5. FIREBOX PURGE PROCEDURE
5.1 With fuel gas valves CLOSED and FD fan running (or natural draft established):
    a) Open all burner registers to maximum air flow
    b) Open stack damper to 100%
    c) Purge firebox for minimum 5 COMPLETE VOLUME CHANGES
    d) Calculate purge time: Firebox volume = 180 m³, air flow rate = [measure at stack]
    e) Typical purge time at natural draft: 15-20 minutes minimum
5.2 During purge, verify:
    a) No fuel gas leaks detected (use portable LEL detector at all valve glands and flanges)
    b) AI-1042 (O2 analyzer) reads 20.5-20.9% (near ambient — confirms no combustible gas present)
    c) All UV flame scanners confirm FLAME OUT
5.3 DO NOT proceed to light-off until purge is complete. Document purge start/end times in logbook.

6. LIGHT-OFF SEQUENCE
6.1 Establish pilot flame:
    a) Select burner #1 (bottom row, center) for initial light-off
    b) Open pilot gas manual valve at burner #1
    c) Verify pilot gas pressure at burner: 0.3-0.5 barg
    d) Press IGNITE on BMS panel — electric spark igniter activates
    e) Observe through peephole — pilot flame should establish within 10 seconds
    f) UV scanner for burner #1 must confirm FLAME DETECTED within 15 seconds
    g) If pilot does not light within 15 seconds: CLOSE pilot valve, RE-PURGE for 5 minutes, then retry
    h) Maximum 3 light-off attempts. After 3 failures: STOP and investigate cause

6.2 Establish main flame on burner #1:
    a) Wait 60 seconds for pilot stabilization
    b) Slowly open fuel gas valve XV-1041 — BMS will ramp to 10% opening over 30 seconds
    c) Observe main flame establishment through peephole
    d) UV scanner must confirm MAIN FLAME within 30 seconds of fuel gas introduction
    e) If main flame does not establish: BMS auto-trips, XV-1041 closes, re-purge required
    f) Once stable, adjust burner #1 register for clean, blue flame with slight orange tips

6.3 Light remaining burners:
    a) Light burners sequentially: #2, #3, #4 (bottom row), then #5, #6, #7, #8 (top row)
    b) Wait minimum 2 minutes between each burner light-off
    c) Monitor firebox temperature balance — maximum 50°C difference between any two zones
    d) Monitor AI-1042 (O2) — should decrease as burners are added. Target: 5-8% during warmup

6.4 Warmup procedure:
    a) Increase fuel gas flow gradually — maximum 5% increment every 5 minutes
    b) Monitor tube skin temperatures TI-1042 and TI-1043
    c) Maximum tube temperature ramp rate: 50°C per hour (to prevent thermal shock)
    d) Introduce crude feed at minimum rate when tube temps reach 200°C
    e) Gradually increase crude feed rate as tube temps rise
    f) Target warmup duration from cold: 6-8 hours to reach normal operating temperature

7. NORMAL OPERATION
7.1 Operating Parameters (steady state):
    | Parameter           | Normal Range  | Low Alarm  | High Alarm | Trip        |
    |---------------------|---------------|------------|------------|-------------|
    | Tube Skin Temp (°C) | 820 - 860     | -          | 880 (TAH)  | 892 (TAHH)  |
    | Stack Temp (°C)     | 280 - 320     | 250        | 380        | 400         |
    | Fuel Gas Press (barg)| 1.8 - 2.2    | 1.5        | 2.8        | 3.2         |
    | Fuel Gas Flow (Nm3/h)| 4500 - 5500  | 3500       | 6500       | -           |
    | Flue Gas O2 (%)     | 2.0 - 3.5     | 1.5        | 5.0        | -           |
    | Firebox Draft (mmWC) | -5 to -15    | -2 (low)   | -25 (high) | -           |

7.2 Routine Monitoring (every 30 minutes):
    a) Record all operating parameters in shift logbook
    b) Check flame pattern through all peepholes — flames should be uniform, no impingement on tubes
    c) Verify tube skin temperature distribution — maximum 30°C spread across passes
    d) Check for hot spots visually — glowing or discolored tubes indicate localized overheating
    e) Monitor fuel gas filter DP — clean or switch if DP exceeds 0.5 bar
    f) Check condensate traps on fuel gas lines — drain as needed

7.3 Combustion Optimization:
    a) Maintain O2 at 2.5-3.0% for optimal efficiency
    b) O2 below 2.0%: Combustion too rich — increase air, risk of CO generation and tube overheating
    c) O2 above 4.0%: Excess air — energy wasted heating extra air, increase stack loss
    d) Adjust individual burner registers to achieve uniform heat distribution
    e) Monthly: Perform combustion efficiency test using portable flue gas analyzer — target efficiency > 88%
    f) Quarterly: Calibrate AI-1042 O2 analyzer using certified span gas

7.4 Tube Skin Temperature Management:
    a) Progressive rise in tube skin temp (>2°C/day trend) indicates fouling/coking — schedule inspection
    b) Sudden localized spike (>20°C in one pass vs others) indicates flame impingement — adjust burner
    c) If TI-1042 or TI-1043 exceeds 870°C: Follow SOP-FH-002 (High Temperature Response)
    d) If any tube skin temp exceeds 880°C (TAH alarm): Reduce fuel immediately per SOP-FH-002
    e) If any tube skin temp exceeds 892°C (TAHH trip): Furnace auto-trips per SOP-FH-003

8. PLANNED SHUTDOWN PROCEDURE
8.1 Reduce heat input gradually over 4-6 hours:
    a) Reduce fuel gas flow by 5% every 15 minutes
    b) Reduce crude feed rate proportionally
    c) Extinguish top-row burners first (#8, #7, #6, #5), then bottom row (#4, #3, #2)
    d) Maintain burner #1 at minimum until tube temps below 400°C
8.2 Final shutdown:
    a) Close fuel gas valve XV-1041
    b) Close pilot gas valve XV-1042
    c) Continue FD fan/natural draft for firebox cooling — minimum 4 hours
    d) Close stack damper only after firebox temperature below 100°C
    e) Document shutdown time and reason in logbook

9. EMERGENCY CONTACTS
    - Shift Supervisor: Extension 2001
    - Plant Manager CDU1: Extension 2010
    - Fire Brigade: Extension 1111
    - HSE Department: Extension 3001
    - Process Engineering: Extension 4001

10. DOCUMENT HISTORY
    | Rev | Date       | Description                              | Author          |
    |-----|------------|------------------------------------------|-----------------|
    | 01  | 15-Mar-2022| Initial issue                            | R. Sharma       |
    | 02  | 10-Sep-2023| Added pre-alarm at 870°C per INC-2024-002| S. Patel        |
    | 03  | 01-Jun-2024| Updated purge procedure per API 556      | R. Sharma       |
    | 04  | 01-Jan-2025| Annual review, updated PPE requirements  | V. Mehta        |

APPENDIX A: Pre-Startup Safety Review Checklist (Form FH-001A)
APPENDIX B: Burner Light-Off Sequence Diagram
APPENDIX C: F-101 P&ID Reference Drawing List
"""),

    ("SOP-FH-002", "Furnace High Temperature Emergency Response", "F-101", "Furnace",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-FH-002 | Rev: 03 | Effective: 01-Jul-2024
Title: CDU1 Fired Heater F-101 — High Tube Temperature Response
Equipment: F-101 CDU1 Fired Heater
Classification: EMERGENCY RESPONSE | Review Cycle: Annual

1. PURPOSE AND SCOPE
1.1 This procedure defines the mandatory response actions when tube skin temperature on F-101 exceeds normal operating limits.
1.2 This is a TIME-CRITICAL procedure. Actions in Section 4 must be initiated within 2 MINUTES of alarm activation.
1.3 Failure to respond promptly may result in tube rupture, hydrocarbon release, and fire.

2. TRIGGER CONDITIONS
2.1 This SOP is activated when ANY of the following conditions occur:
    a) TI-1042 or TI-1043 exceeds 870°C (pre-alarm, operator discretionary)
    b) TI-1042 or TI-1043 exceeds 880°C (TAH alarm — MANDATORY response)
    c) Rate of rise exceeds 3°C per minute on any tube skin thermocouple
    d) Visual observation of glowing tubes or flame impingement through peephole
    e) AI-1042 (Flue Gas O2) drops below 1.5% with concurrent temperature rise

3. RISK ASSESSMENT
3.1 Tube rupture consequences:
    - Release of hot crude oil (>350°C) into firebox
    - Immediate firebox fire with potential for structural damage
    - Potential H2S release if sour crude is being processed
    - Adjacent equipment exposure (heat radiation to nearby vessels and pipe racks)
3.2 Design limits:
    - Tube material: 9Cr-1Mo (ASTM A213 T9), max allowable temp: 900°C
    - Design pressure: 35 barg, design temperature: 450°C (process side)
    - Creep life significantly reduced above 880°C — each hour above 880°C reduces remaining life

4. IMMEDIATE RESPONSE ACTIONS (within 2 minutes of alarm)

4.1 STEP 1: Reduce fuel gas flow
    a) On DCS, set FCV-1041 output to reduce fuel gas flow by 15%
    b) Verify PI-1041 (fuel gas pressure) drops correspondingly
    c) If FCV-1041 does not respond: Switch to manual control and close manually

4.2 STEP 2: Check combustion conditions
    a) Read AI-1042 (Flue Gas O2):
       - If O2 < 2.0%: Rich combustion suspected — go to Step 3a
       - If O2 > 4.0%: Excess air, temperature rise not combustion-related — go to Step 3b
       - If O2 normal (2.0-3.5%): Temperature rise may be due to coking or feed change — go to Step 3c
    b) Record current values of all furnace instruments in logbook

4.3 STEP 3a: Rich Combustion Response
    a) Increase combustion air:
       - If FD fan equipped: Increase fan speed by 10%
       - If natural draft: Open stack damper to 100%, open burner registers by 10%
    b) Check fuel gas composition:
       - Contact gas plant for any recent composition changes
       - Higher calorific value fuel → more heat per unit volume → rich combustion
    c) Check PCV-1041 fuel gas pressure regulator:
       - If PI-1041 > 2.2 barg: Regulator may be drifting — switch to manual pressure control
       - Note: PCV-1041 drift was root cause of INC-2024-003 (Sep 2024)
    d) Verify fuel gas filter DF-110 is not bypassed (bypass introduces unfiltered gas with higher BTU)

4.4 STEP 3b: Excess Air / Non-Combustion Temperature Rise
    a) Check crude feed rate — if reduced, tube residence time increases, causing higher temp
    b) Check crude inlet temperature — if preheat train is running hotter, furnace duty changes
    c) Check for tube fouling/coking:
       - Compare tube skin temp trend over last 7 days — gradual rise = coking
       - Compare Pass 3 (TI-1042) vs Pass 4 (TI-1043) — asymmetric rise = localized coking
    d) If coking suspected: Plan decoking at next opportunity (Ref: SOP-FH-005 Decoking Procedure)

4.5 STEP 3c: Feed Quality / Process Change
    a) Contact lab for latest crude assay results:
       - High asphaltene content (>5%) accelerates coking
       - High salt content causes corrosion and deposit formation
    b) Check desalter performance — poor desalting leads to salt deposits on tubes
    c) Review crude blend changes in last 24 hours

5. ESCALATION PROCEDURES

5.1 If temperature CONTINUES RISING after Step 3 actions (within 5 minutes):
    a) Reduce fuel gas flow by additional 15% (total reduction: 30%)
    b) Reduce crude feed rate by 10% to reduce heat duty requirement
    c) Notify Shift Supervisor immediately
    d) Place fire watch at F-101 with radio communication to control room
    e) Alert fire brigade to standby (Extension 1111)

5.2 If temperature reaches 885°C (within 5°C of trip):
    a) Prepare for emergency shutdown — confirm SIF-1041 is armed
    b) Reduce fuel to minimum stable firing rate
    c) Consider manual shutdown before automatic trip to enable controlled cooldown
    d) Shift Supervisor to authorize emergency shutdown decision

5.3 If temperature reaches 892°C — AUTOMATIC TRIP:
    a) TAHH-1042 activates SIF-1041
    b) XV-1041 and XV-1042 close automatically (fuel gas and pilot gas isolated)
    c) Follow SOP-FH-003 (Emergency Shutdown Procedure) immediately
    d) DO NOT attempt to override or bypass the trip

6. ROOT CAUSE INVESTIGATION GUIDE
6.1 After any TAH alarm activation, a root cause investigation is MANDATORY per SOP-IM-001.
6.2 Common root causes and their indicators:
    | Root Cause                 | Indicators                                          | Typical Timeline    |
    |----------------------------|-----------------------------------------------------|---------------------|
    | Progressive coking         | Gradual temp rise over days/weeks, all passes       | 2-4 weeks           |
    | Localized coking           | One pass temp much higher than others               | 1-2 weeks           |
    | Flame impingement          | Sudden spike on specific pass, visible hot spot      | Minutes             |
    | Fuel gas composition change| O2 drops, fuel pressure normal, sudden onset         | Hours               |
    | Regulator drift (PCV-1041) | PI-1041 trending up, O2 dropping gradually           | Hours-days          |
    | Burner tip damage          | Uneven flame, visible damage through peephole        | Variable            |
    | Air register stuck         | One zone hotter, uneven O2 at stack                  | Variable            |
    | Feed rate reduction        | Temperature rises when feed drops (less heat sink)   | Minutes             |

6.3 Data to preserve:
    a) DCS trend screenshots for 30 minutes before and after event
    b) Alarm log printout
    c) Fuel gas composition analysis (if available)
    d) Crude assay from lab
    e) Operator logbook entries
    f) Any maintenance work orders on F-101 in preceding 7 days

7. RELATED DOCUMENTS
    - SOP-FH-001: Furnace Startup and Normal Operation
    - SOP-FH-003: Furnace Emergency Shutdown
    - SOP-FH-005: Decoking Procedure
    - SOP-IM-001: Incident Investigation Procedure
    - P&ID-CDU1-003: F-101 Fuel Gas System
    - INC-2024-002: Furnace trip due to coking (June 2024)
    - INC-2024-003: Fuel gas regulator drift (September 2024)

8. DOCUMENT HISTORY
    | Rev | Date       | Description                                      |
    |-----|------------|--------------------------------------------------|
    | 01  | 01-Apr-2023| Initial issue                                    |
    | 02  | 01-Oct-2024| Added PCV-1041 check per INC-2024-003 findings   |
    | 03  | 01-Jul-2024| Added pre-alarm at 870°C, updated response times |
"""),

    ("SOP-FH-003", "Furnace Emergency Shutdown and Post-Trip Procedure", "F-101", "Furnace",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-FH-003 | Rev: 03 | Effective: 01-Jan-2025
Title: CDU1 Fired Heater F-101 — Emergency Shutdown and Post-Trip Recovery
Classification: EMERGENCY RESPONSE — CRITICAL | Review Cycle: Annual

1. PURPOSE
This procedure covers the immediate actions, post-trip checks, and restart authorization for F-101 following an emergency shutdown (automatic trip or manual ESD).

2. AUTOMATIC TRIP ACTIONS (performed by SIS — no operator action required)
2.1 When TAHH-1042 activates at 892°C:
    - SIF-1041 de-energizes → XV-1041 (fuel gas) CLOSES in <3 seconds
    - XV-1042 (pilot gas) CLOSES
    - BMS goes to LOCKOUT state
    - DCS alarm "F-101 EMERGENCY SHUTDOWN" activates (Priority 1, audible)
    - Event logged in SIS event recorder with timestamp

3. IMMEDIATE OPERATOR ACTIONS (within 5 minutes of trip)
3.1 Confirm isolation:
    a) Verify XV-1041 position indicator shows CLOSED on DCS and locally
    b) Verify XV-1042 position indicator shows CLOSED
    c) Verify BMS is in LOCKOUT (not READY) — prevents accidental re-ignition
    d) If ANY valve does not show closed: MANUALLY close upstream block valve MV-1041

3.2 Maintain cooling:
    a) FD fan (if installed) MUST CONTINUE RUNNING — provides cooling airflow through firebox
    b) Stack damper: Keep at 100% OPEN
    c) DO NOT close air registers — maximum air flow needed for heat removal
    d) Minimum cooling purge time: 15 minutes with FD fan, 30 minutes natural draft only

3.3 Monitor tube temperatures:
    a) TI-1042 and TI-1043 should begin declining within 5 minutes of fuel gas cutoff
    b) If temperatures NOT declining after 10 minutes:
       - Possible coke fire inside tubes (coke can self-ignite at high temps)
       - Alert fire brigade immediately
       - Prepare to inject steam into firebox through snuffing steam connection SS-1041
       - DO NOT use water — thermal shock risk on hot tubes

3.4 Process side:
    a) Crude feed pump P-401: KEEP RUNNING initially — crude flow cools the tubes from inside
    b) Reduce crude feed rate gradually over 30 minutes (do not stop abruptly — thermal shock risk)
    c) Monitor F-101 outlet temperature — should decline steadily
    d) If process side pressure increases unexpectedly: possible tube leak — isolate immediately

3.5 Notifications:
    a) Shift Supervisor: Immediately
    b) Plant Manager CDU1: Within 15 minutes
    c) HSE Department: Within 30 minutes
    d) Process Engineering: Within 1 hour
    e) If any injury, environmental release, or fire: Follow Emergency Response Plan (ERP)

4. POST-TRIP INVESTIGATION (within 24 hours)
4.1 Data collection:
    a) Download DCS trend data: 60 minutes before trip to 30 minutes after
    b) Download SIS event log: confirm trip cause and valve closure times
    c) Download alarm chronological log
    d) Photograph firebox interior through peepholes (if safe to access)
    e) Collect fuel gas sample for lab analysis (composition, moisture, contaminants)
    f) Record all maintenance work performed on F-101 in preceding 30 days

4.2 Inspection requirements:
    a) Visual inspection of all tubes through peepholes (after cooldown below 200°C)
    b) Check for tube discoloration, sagging, or bulging
    c) Check for coke deposits — dark, rough surface on tube exterior
    d) Inspect burner tips for damage or misalignment
    e) Check refractory for cracks or spalling
    f) If tube damage suspected: UT (ultrasonic thickness) measurement required before restart

4.3 Form investigation team per SOP-IM-001:
    a) Team members: Shift Supervisor, Process Engineer, Maintenance Engineer, HSE representative
    b) Complete 5-Why analysis
    c) Review similar past incidents: INC-2024-002 (coking), INC-2024-003 (regulator drift)
    d) Investigation report due within 7 days

5. RESTART AUTHORIZATION REQUIREMENTS
5.1 Before restart, ALL of the following must be completed:
    a) Root cause identified and documented
    b) Corrective actions for identified root cause implemented or risk-accepted by Plant Manager
    c) All safety interlocks tested satisfactory:
       - TAHH-1042 trip test: simulate input → verify XV-1041 and XV-1042 close
       - UV flame scanner test: verify FLAME OUT detection
       - BMS sequence test: verify lockout, purge permissive, light-off sequence
    d) Tube inspection completed — no damage found (or damaged tubes plugged)
    e) If any modification made: MOC (Management of Change) approved per SOP-MOC-001
    f) PSSR (Pre-Startup Safety Review) completed — Form FH-001A signed
    g) Restart authorized in writing by Plant Manager CDU1 (minimum authority level)

5.2 Restart procedure:
    a) Follow SOP-FH-001 Section 5 (Firebox Purge) — FULL purge required
    b) Follow SOP-FH-001 Section 6 (Light-Off Sequence)
    c) Extended monitoring: First 4 hours after restart — 15-minute logging interval (vs normal 30-minute)
    d) If tube temp approaches 870°C within first 24 hours: investigate immediately — root cause may not be resolved

6. RELATED DOCUMENTS
    - SOP-FH-001: Startup and Normal Operation
    - SOP-FH-002: High Temperature Response
    - SOP-IM-001: Incident Investigation Procedure
    - SOP-MOC-001: Management of Change
    - ERP-001: Site Emergency Response Plan
"""),

    # ── C-301 Compressor SOPs ──
    ("SOP-RM-001", "Compressor Vibration Monitoring and Bearing Health Management", "C-301", "Compressor",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-RM-001 | Rev: 05 | Effective: 01-Mar-2025
Title: C-301 Ethylene Cracker Compressor — Vibration Monitoring and Bearing Health
Equipment: C-301 Centrifugal Compressor (15 MW, 10,000 RPM, 5-stage)
Classification: RELIABILITY CRITICAL | Review Cycle: Annual

1. PURPOSE AND SCOPE
1.1 This procedure establishes the vibration monitoring program for C-301, including alarm thresholds, response actions, diagnostic procedures, and bearing replacement criteria.
1.2 C-301 is classified as Criticality A — no installed spare. Unplanned failure results in complete cracker unit shutdown. Estimated production loss: ₹2-5 Crore per day.
1.3 Applicable to: Rotating equipment engineers, vibration analysts, condition monitoring technicians, operators.

2. MONITORING SYSTEM CONFIGURATION
2.1 Online Continuous Monitoring (Bently Nevada 3500 system):
    | Channel | Tag     | Measurement              | Probe Type      | Location         |
    |---------|---------|--------------------------|-----------------|------------------|
    | 1       | VI-3011 | Radial Vibration (X)     | Proximity probe | Drive End (DE)   |
    | 2       | VI-3012 | Radial Vibration (Y)     | Proximity probe | Non-Drive End    |
    | 3       | VI-3013 | Axial Vibration           | Proximity probe | DE, axial        |
    | 4       | TI-3011 | Bearing Temp DE           | RTD embedded    | DE journal       |
    | 5       | TI-3012 | Bearing Temp NDE          | RTD embedded    | NDE journal      |
    | 6       | TI-3013 | Thrust Bearing Temp       | RTD embedded    | Thrust pad       |
    | 7       | XI-3011 | Oil Debris Count          | MetalSCAN       | Lube oil return  |
    | 8       | SI-3011 | Shaft Speed               | Keyphasor       | DE coupling      |
    | 9       | PI-3011 | Suction Pressure          | Transmitter     | Suction flange   |
    | 10      | PI-3012 | Discharge Pressure        | Transmitter     | Discharge flange |

2.2 Offline Spectrum Analysis (Monthly):
    - Portable analyzer: CSI 2140 or equivalent
    - Measurement points: 12 points per survey (3 per bearing housing × 4 housings)
    - Frequency range: 0-500x RPM (0-83 kHz at 10,000 RPM)
    - Resolution: 3200 lines minimum
    - Averaging: 4 averages per measurement

3. ALARM THRESHOLDS (per ISO 10816-3, Group 1 machines, rigid foundation)
3.1 Overall vibration velocity (mm/s RMS):
    | Zone | Range (mm/s) | Condition      | Action Required                              |
    |------|-------------|----------------|----------------------------------------------|
    | A    | 0 - 2.3    | Good           | Normal operation, no action                   |
    | B    | 2.3 - 3.5  | Acceptable     | Normal operation, trend monitoring             |
    | C    | 3.5 - 7.0  | Alert          | Investigate within 7 days, increase monitoring |
    | D    | 7.0 - 11.0 | Danger         | Plan shutdown within 48 hours                  |
    | Trip | > 11.0     | Trip           | Automatic trip, immediate shutdown              |

3.2 Bearing temperature thresholds:
    | Level     | DE (°C)  | NDE (°C) | Thrust (°C) | Action                     |
    |-----------|----------|----------|-------------|----------------------------|
    | Normal    | 55-75    | 52-72    | 55-70       | Routine monitoring          |
    | Alert     | 75-85    | 72-82    | 70-80       | Investigate, check lube oil |
    | Alarm     | 85-95    | 82-92    | 80-90       | Plan shutdown within 7 days |
    | Trip      | >110     | >105     | >100        | Automatic trip              |

3.3 Oil debris (ppm Fe equivalent):
    | Level     | Threshold | Action                                    |
    |-----------|-----------|-------------------------------------------|
    | Normal    | < 30      | Routine monitoring                         |
    | Alert     | 30-50     | Increase sampling to weekly, trend closely |
    | Alarm     | 50-80     | Plan bearing inspection within 2 weeks     |
    | Critical  | > 80      | Shutdown within 48 hours for inspection     |

4. RESPONSE PROCEDURES

4.1 ZONE C RESPONSE (Vibration 3.5-7.0 mm/s — ALERT):
    a) Increase online monitoring review frequency to every 4 hours
    b) Schedule offline spectrum analysis within 48 hours
    c) Check bearing temperatures and oil debris for correlation:
       - Vibration + temp + debris ALL trending up = bearing defect (high confidence)
       - Vibration up alone = imbalance, misalignment, or process-related
    d) Review process conditions:
       - Check suction and discharge pressures for changes
       - Check anti-surge valve position — operating near surge?
       - Check shaft speed — any speed changes?
    e) If process conditions unchanged → mechanical issue:
       - Schedule bearing inspection at next opportunity
       - Pre-order spare bearings (lead time: 2 days from central warehouse)
       - Prepare contingency plan for unit shutdown

4.2 ZONE D RESPONSE (Vibration 7.0-11.0 mm/s — DANGER):
    a) IMMEDIATELY increase monitoring to continuous review
    b) Notify Shift Supervisor, Rotating Equipment Engineer, Plant Manager
    c) Collect oil sample for LABORATORY analysis:
       - Send to lab for wear particle analysis (spectrometric + ferrographic)
       - Request URGENT (same-day) results
    d) Schedule shutdown within 48 HOURS — this is a HARD DEADLINE
    e) Pre-position maintenance crew and tools:
       - Spare bearings confirmed available (DE: SKF 23140 CCK/W33, NDE: SKF 23136 CCK/W33)
       - Alignment tools, dial indicators, torque wrenches staged
       - Crane availability confirmed (for coupling guard removal)
    f) Prepare detailed maintenance work pack per SOP-RM-002

4.3 TRIP RESPONSE (Vibration > 11.0 mm/s):
    a) Compressor trips automatically — SIS shuts suction and discharge block valves
    b) DO NOT attempt restart without investigation
    c) Allow rotor to coast down — monitor coastdown vibration signature (diagnostic value)
    d) After complete stop: Bar rotor by hand — check for rubs or seizure
    e) Initiate incident investigation per SOP-IM-001
    f) Bearing inspection MANDATORY before any restart attempt

5. VIBRATION SPECTRUM ANALYSIS GUIDE
5.1 Common fault frequencies at 10,000 RPM (166.7 Hz):
    | Fault               | Primary Frequency        | Secondary           | Phase Behavior     |
    |---------------------|-------------------------|---------------------|--------------------|
    | Imbalance           | 1x RPM (166.7 Hz)      | -                   | Stable, repeatable |
    | Misalignment        | 1x and 2x RPM          | Axial component     | Stable             |
    | Bearing inner race  | BPFI (varies by bearing)| Harmonics + sidebands| Increasing         |
    | Bearing outer race  | BPFO (varies by bearing)| Harmonics           | Increasing         |
    | Bearing cage        | FTF (~0.4x RPM)        | With BPFO/BPFI      | Erratic            |
    | Oil whirl           | ~0.43x RPM (sub-sync)  | -                   | Unstable           |
    | Oil whip            | ~0.43x RPM (locked)    | -                   | Resonance locked   |
    | Surge               | Broad, random           | Pressure oscillation| Periodic bursts    |
    | Rub                 | Sub-harmonics, truncated| Higher harmonics    | Intermittent       |

5.2 Bearing defect frequencies for C-301 (reference only — verify with bearing datasheet):
    DE Bearing (SKF 23140 CCK/W33): BPFO = 8.1x, BPFI = 11.9x, BSF = 5.2x, FTF = 0.41x
    NDE Bearing (SKF 23136 CCK/W33): BPFO = 7.8x, BPFI = 12.2x, BSF = 4.9x, FTF = 0.39x

6. OIL ANALYSIS PROGRAM
6.1 Sampling frequency:
    - Routine: Monthly (from lube oil return line sample point SP-3011)
    - Alert condition: Weekly
    - Alarm condition: Daily (or before planned shutdown)
6.2 Tests required:
    - Spectrometric analysis (Fe, Cu, Sn, Pb, Cr, Al, Si) — identifies wear metals
    - Ferrographic analysis — identifies wear particle morphology (cutting, fatigue, sliding)
    - Viscosity at 40°C — indicates oil degradation or contamination
    - Water content (Karl Fischer) — max 200 ppm, higher indicates cooler leak
    - Particle count (ISO 4406) — target: 17/15/12 or better

7. RELATED DOCUMENTS
    - SOP-RM-002: Bearing Replacement Procedure
    - SOP-RM-003: Compressor Surge Prevention
    - SOP-IM-001: Incident Investigation Procedure
    - INC-2024-001: C-301 bearing failure (August 2024) — KEY LEARNING
    - Vendor Manual: Elliott DYR-5 Compressor O&M Manual
    - ISO 10816-3: Mechanical vibration evaluation
"""),

    ("SOP-RM-002", "Compressor Bearing Replacement and Alignment Procedure", "C-301", "Compressor",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-RM-002 | Rev: 03 | Effective: 01-Jan-2025
Title: C-301 Ethylene Cracker Compressor — Bearing Replacement and Alignment
Classification: MAINTENANCE CRITICAL | Estimated Duration: 36-48 hours

1. PURPOSE
This procedure covers the complete bearing replacement for C-301, from shutdown through restart, including shaft alignment verification.

2. PRE-SHUTDOWN PREPARATION (Complete 48 hours before planned shutdown)
2.1 Spare parts confirmed:
    - DE Journal Bearing: SKF 23140 CCK/W33 (1 set) — Warehouse Location: W3-R12-S04
    - NDE Journal Bearing: SKF 23136 CCK/W33 (1 set) — Warehouse Location: W3-R12-S05
    - Thrust Bearing Pads: Kingsbury 6" LEG (1 set) — Warehouse Location: W3-R12-S06
    - O-rings, gaskets: Bearing housing gasket kit K-3011 — Warehouse Location: W3-R15-S01
    - Lube oil: ISO VG 32 turbine oil, 200 liters (for system flush and refill)

2.2 Tools and equipment:
    - Hydraulic bearing puller (rated for 140mm bore minimum)
    - Induction heater (for bearing installation — heat to 80°C)
    - Dial indicator set with magnetic bases (for alignment)
    - Torque wrench set (calibrated within 30 days)
    - Micrometer set (0-150mm range, for shaft journal measurement)
    - Crane: 5-ton minimum, positioned at F-101 area — booked with logistics

2.3 Permits and isolation:
    - Process isolation: Suction and discharge block valves CLOSED, locked, tagged
    - Electrical isolation: Motor breaker OPEN, locked, tagged at MCC-301
    - LOTO verification: 2-person verification per SOP-SAFE-003
    - Confined space entry permit: If entering bearing housing (gas-free certificate required)
    - Hot work permit: If any grinding, welding, or flame cutting needed

3. SHUTDOWN AND DISASSEMBLY
3.1 Controlled shutdown:
    a) Reduce compressor load to minimum stable throughput (per operator)
    b) Close anti-surge valve to 100% open (full recycle)
    c) Trip compressor from DCS — verify motor de-energizes
    d) Verify complete rotor stop (SI-3011 reads 0 RPM)
    e) Wait minimum 2 hours for bearing temperature to drop below 50°C

3.2 Coupling removal:
    a) Remove coupling guard bolts (16x M20, torque reference: 280 Nm)
    b) Lift coupling guard with crane (weight: ~450 kg)
    c) Mark coupling halves for reassembly orientation
    d) Remove coupling spacer — note shim pack thickness (record for alignment reference)
    e) Record coupling hub runout: max 0.025 mm TIR (Total Indicated Runout)

3.3 Bearing housing disassembly (DE side first):
    a) Drain oil from bearing housing (through drain plug DP-3011)
    b) Disconnect oil supply and return lines — plug open ends
    c) Disconnect temperature probe TI-3011 wiring
    d) Remove bearing housing end cover bolts (24x M16, torque: 180 Nm)
    e) Remove end cover — inspect for signs of contact or scoring
    f) Install shaft support tool (SST-301) to prevent shaft dropping when bearing removed
    g) Extract bearing using hydraulic puller — apply even pressure, DO NOT USE HAMMER
    h) Inspect bearing:
       - Document condition: scoring, spalling, pitting, discoloration
       - Photograph for investigation report
       - Measure bearing clearance with feeler gauge
       - Retain failed bearing for laboratory failure analysis

4. SHAFT AND HOUSING INSPECTION
4.1 Shaft journal inspection:
    a) Clean journal surface with lint-free cloth and solvent
    b) Visual inspection: no scoring, pitting, or corrosion
    c) Micrometer measurement at 4 positions (0°, 90°, 180°, 270°):
       - DE journal diameter nominal: 140.000 +0.000/-0.025 mm
       - NDE journal diameter nominal: 136.000 +0.000/-0.025 mm
    d) Maximum journal runout: 0.025 mm TIR (check with dial indicator on V-blocks)
    e) Surface finish: Ra 0.4 μm maximum (use surface roughness comparator)
    f) If journal out of spec: STOP — contact OEM for disposition (may require shaft repair or replacement)

4.2 Bearing housing inspection:
    a) Clean bore with solvent
    b) Measure housing bore diameter: must match bearing OD within 0.025-0.050 mm interference
    c) Check for fretting corrosion (orange/brown powdery residue at bore surface)
    d) If fretting found: Dress bore surface and apply retaining compound (Loctite 620)

5. BEARING INSTALLATION
5.1 New bearing preparation:
    a) Remove bearing from packaging — verify part number matches specification
    b) Inspect new bearing: rotate by hand — must turn smoothly with no roughness
    c) Measure bearing bore and OD — record in maintenance log

5.2 Heating and installation:
    a) Heat bearing in oil bath or induction heater to 80°C (±5°C)
    b) NEVER heat above 120°C — damages bearing cage and grease
    c) Once at temperature, slide bearing onto shaft — should slip on easily with interference fit
    d) Push bearing firmly against shoulder — hold in position until bearing cools and grips shaft
    e) Verify bearing is fully seated — zero gap between bearing face and shaft shoulder

5.3 Reassembly:
    a) Reinstall bearing housing end cover — new gasket, torque bolts in star pattern
    b) Reconnect oil supply and return lines — new O-rings at all connections
    c) Reconnect TI-3011 temperature probe
    d) Repeat entire process for NDE bearing

6. SHAFT ALIGNMENT
6.1 Method: Reverse dial indicator (or laser alignment if available)
6.2 Acceptance criteria (per API 610 / vendor specification):
    - Offset: Maximum 0.05 mm at coupling
    - Angular: Maximum 0.05 mm per 100 mm of coupling spacer length
6.3 Alignment procedure:
    a) Install dial indicators on both coupling hubs
    b) Take readings at 0°, 90°, 180°, 270° positions
    c) Calculate offset and angular misalignment
    d) Adjust motor position using shims (vertical) and jackscrews (horizontal)
    e) Repeat measurements until within tolerance
    f) Record final alignment values in maintenance log — this is the new baseline

7. PRE-STARTUP CHECKS
7.1 Fill lube oil system with fresh ISO VG 32 oil — verify level in sight glass
7.2 Run oil pump for minimum 30 minutes — check for leaks at all connections
7.3 Verify oil pressure at bearings: minimum 1.5 barg
7.4 Verify oil temperature: 35-45°C (may need to circulate through cooler)
7.5 Bar rotor by hand (using barring gear) — must rotate freely with no rubs
7.6 Start auxiliary oil pump — verify pressure and flow to all bearings
7.7 Test all safety interlocks: vibration trip, temperature trip, low oil pressure trip

8. INITIAL STARTUP AND MONITORING
8.1 Start motor — allow to reach full speed
8.2 Run at minimum load for 1 hour — monitor continuously:
    a) Vibration: VI-3011 and VI-3012 must be below 2.5 mm/s (Zone A/B boundary)
    b) Bearing temps: TI-3011 and TI-3012 must stabilize below 70°C
    c) Oil debris: XI-3011 should drop to <20 ppm after initial flush
8.3 Baseline vibration measurement: Full spectrum analysis within 24 hours
8.4 First oil sample: Within 24 hours of startup — check for installation debris
8.5 Extended monitoring period: Daily spectrum analysis for first 7 days
"""),

    # ── E-201 Heat Exchanger SOP ──
    ("SOP-HX-001", "Heat Exchanger Fouling Management and Cleaning Procedure", "E-201", "HeatExchanger",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-HX-001 | Rev: 03 | Effective: 01-Jan-2025
Title: E-201 Naphtha-Crude Heat Exchanger — Fouling Detection, Monitoring, and Cleaning
Equipment: E-201 Shell & Tube Heat Exchanger (BEM type, 4-pass tube side, single pass shell)
Classification: OPERATIONAL | Review Cycle: Annual

1. PURPOSE
1.1 Defines the fouling monitoring program, cleaning trigger criteria, and cleaning procedures for E-201.
1.2 E-201 is part of the crude preheat train — fouling directly impacts CDU throughput and energy efficiency.
1.3 Based on lessons from INC-2025-001 (March 2025) where deferred cleaning caused 5% throughput reduction.

2. FOULING MONITORING INSTRUMENTS
    | Tag      | Measurement              | Normal Range | Alarm    | Trip  |
    |----------|--------------------------|-------------|----------|-------|
    | TI-2011  | Shell Inlet Temp         | 180-200°C   | 150/220  | -     |
    | TI-2012  | Shell Outlet Temp        | 120-140°C   | 100/160  | -     |
    | TI-2013  | Tube Inlet Temp          | 25-35°C     | 15/50    | -     |
    | TI-2014  | Tube Outlet Temp         | 85-105°C    | 70/120   | -     |
    | TI-2015  | Approach Temperature     | 8-15°C      | 5/22     | 30    |
    | PDI-2011 | Tube Side Pressure Drop  | 0.3-0.8 bar | 0.1/1.5  | 2.0   |

2.1 Approach Temperature Calculation:
    Approach Temp = TI-2011 (hot fluid out) - TI-2014 (cold fluid out)
    = Shell outlet temp - Tube outlet temp
    Lower approach temp = better heat transfer. Rising approach = fouling.

2.2 Heat Transfer Coefficient (U-value) tracking:
    a) Calculate weekly using: Q = U × A × LMTD
    b) Design U-value: 450 W/m²·K
    c) Clean U-value (measured after cleaning): typically 400-430 W/m²·K
    d) Fouled U-value trigger for cleaning: <300 W/m²·K (33% reduction from clean)

3. FOULING DETECTION AND TRENDING
3.1 Daily checks:
    a) Record approach temperature TI-2015 in shift log
    b) Record pressure drop PDI-2011 in shift log
    c) If either parameter shows >5% increase from previous week: flag in weekly report

3.2 Weekly analysis:
    a) Plot approach temperature trend (min 4-week rolling)
    b) Calculate fouling rate: °C increase per week
    c) Predict time to reach cleaning trigger (22°C alarm)
    d) Update maintenance planning if cleaning predicted within 4 weeks

3.3 Fouling rate benchmarks:
    | Crude Type        | Typical Fouling Rate | Expected Cleaning Interval |
    |-------------------|---------------------|---------------------------|
    | Light sweet crude | 0.3-0.5°C/week     | 12-18 months              |
    | Medium sour crude | 0.5-1.0°C/week     | 6-12 months               |
    | Heavy/waxy crude  | 1.0-2.0°C/week     | 3-6 months                |
    | Winter operation  | 1.5-2.5°C/week     | 3-4 months (wax deposition)|

4. CLEANING TRIGGER CRITERIA
4.1 PLANNED cleaning (schedule at next opportunity):
    - Approach temp > 18°C for 7 consecutive days
    - OR Pressure drop PDI-2011 > 1.2 bar
    - OR U-value dropped below 320 W/m²·K

4.2 URGENT cleaning (within 1 week):
    - Approach temp > 22°C (alarm level)
    - OR Pressure drop > 1.5 bar (alarm level)
    - OR CDU throughput has been reduced due to preheat limitation
    - Reference: INC-2025-001 — cleaning was deferred from "planned" to beyond "urgent", resulting in throughput loss

4.3 EMERGENCY cleaning:
    - Approach temp > 28°C
    - OR Pressure drop > 2.0 bar (trip level)
    - OR Complete loss of heat transfer indicated by tube outlet temp declining to near inlet temp

5. CLEANING PROCEDURES

5.1 Chemical Cleaning In-Place (CIP) — for organic fouling:
    a) Preparation:
       - Confirm chemical cleaning contractor and chemicals are available
       - Chemical: 5% NaOH (caustic soda) solution for organic deposits
       - Alternative: Proprietary solvent (e.g., Nalco EC9050A) for heavy wax
       - Volume required: 2x tube side volume = approximately 4 m³
       - Temperature: Circulate at 80°C for optimal dissolution
    b) Isolation:
       - Close tube side inlet and outlet block valves
       - Drain tube side to drain header
       - Install chemical cleaning connections at tube inlet and outlet nozzles
    c) Circulation:
       - Connect chemical cleaning skid (pump, heater, tank, filter)
       - Fill tube side with cleaning solution
       - Circulate for 4-6 hours at 80°C
       - Monitor solution pH and dissolved solids — stop when pH stabilizes
    d) Rinse:
       - Drain cleaning solution to chemical waste tank (NOT to oily water sewer)
       - Rinse with fresh water: 3 complete volume changes
       - Final rinse with condensate or demineralized water
    e) Recommission:
       - Remove cleaning connections, reinstall process piping
       - Verify no leaks
       - Record post-cleaning approach temperature as new baseline

5.2 Mechanical Cleaning (Hydroblasting) — for hard deposits:
    a) Required when chemical cleaning does not restore approach temp below 12°C
    b) Requires exchanger to be taken offline and opened
    c) Remove tube side channel cover (24x M24 studs, torque: 450 Nm)
    d) Hydroblast tubes at 1000-1500 bar pressure using rotating lance
    e) Inspect tube ends for erosion or damage after blasting
    f) Reassemble with new channel cover gasket

5.3 Bundle Replacement — for severe, recurring fouling:
    a) Schedule during turnaround only (requires crane, rigging)
    b) Consider upgraded tube material (titanium) or enhanced tube surfaces
    c) Lead time for new bundle: 16-20 weeks

6. ANTI-FOULING MEASURES
6.1 Chemical injection: Nalco EC9020A anti-foulant, continuous injection at tube inlet
    - Dosage: 10-15 ppm based on crude flow rate
    - Verify injection pump is operating — check daily
6.2 Crude quality management:
    - Limit asphaltene content to <5% in crude blend
    - Limit BS&W (basic sediment & water) to <0.5%
    - Ensure desalter efficiency >95%
6.3 Velocity management:
    - Maintain tube side velocity >1.5 m/s (prevents settling)
    - Minimum crude flow through E-201: 180 m³/h (below this, fouling accelerates)

7. RELATED DOCUMENTS
    - INC-2025-001: E-201 severe fouling incident (March 2025)
    - P&ID-CDU1-002: Crude Preheat Train
    - TEMA Standards (Tubular Exchanger Manufacturers Association)
"""),

    # ── P-401 Pump SOP ──
    ("SOP-PM-001", "Pump Mechanical Seal Monitoring and Emergency Response", "P-401", "Pump",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-PM-001 | Rev: 04 | Effective: 01-Feb-2025
Title: P-401 Crude Charge Pump — Mechanical Seal Monitoring and Leak Response
Equipment: P-401A/B Centrifugal Pump (Sulzer MSD 150-400, dual mechanical seal, Plan 53B)
Classification: SAFETY CRITICAL — hydrocarbon service | Review Cycle: Annual

1. PURPOSE
1.1 P-401 handles hot crude oil (120°C, 16 barg). Seal failure releases flammable hydrocarbon.
1.2 This SOP covers seal health monitoring, degradation response levels, and emergency switchover to standby pump P-401B.
1.3 Updated based on findings from INC-2025-002 (January 2025 seal failure).

2. SEAL SYSTEM DESCRIPTION
2.1 Seal type: John Crane Type 2800 dual cartridge, Plan 53B
2.2 Barrier fluid: Pressurized synthetic oil, maintained 2 barg above process by nitrogen blanket
2.3 Monitoring instruments:
    | Tag      | Measurement          | Normal   | Alert  | Alarm  | Trip   |
    |----------|---------------------|----------|--------|--------|--------|
    | PI-4012  | Seal Barrier Pressure| 2.0-3.0  | 1.8    | 1.5    | 1.0    |
    | TI-4011  | Bearing Temperature  | 45-65    | 70     | 85     | 100    |
    | VI-4011  | Vibration            | 1.0-3.0  | 3.5    | 5.5    | 8.0    |
    | FI-4011  | Process Flow         | 180-220  | 160    | 150    | -      |
    | PI-4011  | Discharge Pressure   | 12-16    | 10/18  | 8/20   | 6/22   |
    | LI-4012  | Barrier Fluid Level  | 50-70%   | 40%    | 30%    | 20%    |
    | PDAH-4012| Seal Flush Filter DP | <0.3 bar | 0.3    | 0.5    | -      |

3. SEAL DEGRADATION RESPONSE LEVELS

3.1 LEVEL 1 — EARLY WARNING (PI-4012: 1.8-2.0 barg):
    a) Increase monitoring frequency to every 4 hours
    b) Check barrier fluid level LI-4012 — top up if below 50%
    c) Check nitrogen blanket pressure — should be 2 barg above process
    d) Inspect seal flush filter PDAH-4012 — clean if DP > 0.3 bar
       NOTE: Blocked filter was contributing factor in INC-2025-002
    e) Check for visible leakage at seal gland area (use flashlight, look for drips/stains)
    f) Schedule seal replacement at next planned opportunity (2-4 weeks)
    g) Verify standby pump P-401B is available for immediate switchover

3.2 LEVEL 2 — DEGRADED (PI-4012: 1.5-1.8 barg):
    a) Plan seal replacement within 1 WEEK
    b) Confirm spare seal is available: John Crane 2800 cartridge, Size 150
    c) Confirm P-401B is tested and ready (start on weekly test run)
    d) Prepare isolation and LOTO plan for P-401A
    e) Alert maintenance supervisor and planner
    f) Check vibration VI-4011 — if also elevated, seal AND bearing may be damaged
    g) Monitor barrier fluid consumption — if refilling more than 1 liter/day, inner seal is leaking

3.3 LEVEL 3 — CRITICAL (PI-4012 < 1.5 barg OR visible heavy leak):
    a) INITIATE IMMEDIATE SWITCHOVER TO P-401B
    b) Switchover procedure (target: complete within 5 minutes):
       1) Start P-401B (confirm running and at pressure)
       2) Open P-401B discharge valve gradually (over 30 seconds)
       3) Simultaneously close P-401A discharge valve
       4) When P-401A flow reaches zero: trip P-401A motor from DCS
       5) Close P-401A suction valve
       6) Verify CDU crude flow is stable on P-401B
    c) Isolate P-401A: Close suction valve, discharge valve, apply LOTO
    d) If heavy leak with hydrocarbon spray:
       - Activate area H2S/LEL alarm manually if not already activated
       - Evacuate non-essential personnel from area
       - Call fire brigade (Extension 1111) for standby
       - Do NOT attempt to tighten seal gland while pump is running
    e) Emergency seal replacement per maintenance work pack

4. SEAL REPLACEMENT OVERVIEW (Ref: John Crane Installation Manual JC-2800-IM)
4.1 Estimated duration: 8-12 hours (including alignment check)
4.2 Critical steps:
    - Remove coupling spacer (record alignment baseline first)
    - Remove seal gland plate (8x M12 studs)
    - Extract cartridge seal assembly as a unit
    - Inspect shaft sleeve: max 0.025 mm runout, no scoring
    - Install new cartridge seal — ensure setting clips are in position
    - Remove setting clips ONLY after gland plate is torqued
    - Fill barrier fluid system, pressurize with nitrogen
    - Verify zero leakage during 30-minute pressure hold test

5. POST-MAINTENANCE STARTUP
5.1 Run pump on minimum flow for 30 minutes
5.2 Verify: PI-4012 stable at 2.0-3.0 barg, no barrier fluid consumption
5.3 Check vibration: must be below 2.0 mm/s
5.4 Check bearing temperature: must stabilize below 60°C
5.5 Switch CDU flow back to P-401A when stable (reverse of switchover procedure)

6. RELATED DOCUMENTS
    - INC-2025-002: P-401 seal failure (January 2025) — KEY LEARNING
    - SOP-SAFE-003: Lock Out Tag Out Procedure
    - John Crane Type 2800 Installation Manual
    - API 682: Pumps — Shaft Sealing Systems
"""),

    # ── V-501 Vessel SOP ──
    ("SOP-VS-001", "Vessel Overpressure Protection and Level Management", "V-501", "Vessel",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-VS-001 | Rev: 02 | Effective: 01-Jan-2025
Title: V-501 Atmospheric Column Reflux Drum — Overpressure Protection and Level Management
Equipment: V-501 Horizontal Drum (Design: 3.5 barg, 180°C, Volume: 25 m³)
Classification: SAFETY CRITICAL | Review Cycle: Annual

1. PURPOSE
Covers normal operation, overpressure response, and high/low level management for V-501.
V-501 receives overhead vapor from atmospheric column C-101. Proper level and pressure control is essential for stable column operation.

2. OPERATING PARAMETERS
    | Parameter           | Normal    | Lo Alarm | Hi Alarm | Lo-Lo Trip | Hi-Hi Trip |
    |---------------------|-----------|----------|----------|------------|------------|
    | Level LI-5011 (%)   | 40-60     | 20       | 80       | 10         | 90         |
    | Pressure PI-5011    | 1.0-1.8   | 0.5      | 2.5      | 0.3        | 3.0        |
    | Temperature TI-5011 | 90-110°C  | 75       | 130      | -          | 150        |

2.1 Pressure Relief:
    - PSV-5011: Set pressure 3.5 barg (design pressure), relieving to flare
    - PSV tested per API 576: Last test date [check maintenance records], next due [12 months from last]
    - Rupture disc RD-5011: Set at 3.8 barg, downstream of PSV (for corrosive service protection)

2.2 Level Control:
    - LCV-5011: Reflux drum outlet to naphtha rundown — controls level
    - LCV-5012: Reflux flow back to C-101 column — controls reflux ratio
    - High level interlock: LAHH-5011 at 90% → trips overhead condenser fans (reduces condensation)
    - Low level interlock: LALL-5011 at 10% → closes LCV-5012 (stops reflux, protects pump cavitation)

3. OVERPRESSURE RESPONSE
3.1 If PI-5011 exceeds 2.0 barg (above normal):
    a) Check LCV-5011 position — should be open, allowing liquid outflow
    b) Check if downstream is blocked (naphtha rundown line, storage tank)
    c) Check for non-condensable gas accumulation — vent through XV-5011 to flare if needed
    d) Check overhead condenser performance — if condenser is fouled, vapor condensation is reduced
    e) Check column overhead temperature — if too hot, more vapor reaches drum

3.2 If PI-5011 exceeds 2.5 barg (PAH alarm):
    a) Open XV-5011 emergency vent to flare (manual from DCS)
    b) Reduce column C-101 heat input (reduce F-101 firing or reboiler steam)
    c) Notify shift supervisor
    d) Check PSV-5011 — if pressure reaches 3.5 barg, PSV should lift automatically
    e) If PSV does not lift at set pressure: CRITICAL SAFETY ISSUE — evacuate area, emergency shutdown

3.3 Reference: INC-2025-003 (April 2025) — overpressure caused by LCV-5011 stem binding.
    Key learning: Valve stroke testing should be performed monthly, not quarterly.

4. HIGH LEVEL RESPONSE
4.1 If LI-5011 exceeds 80% (LAH):
    a) Check LCV-5011 — should be opening to increase outflow
    b) If LCV-5011 is already fully open: downstream restriction suspected
    c) Check naphtha rundown tank level — if full, no room for V-501 liquid
    d) Reduce reflux from LCV-5012 (sends less liquid back, reduces drum intake)
    e) If level continues rising above 85%: prepare to reduce column feed rate

4.2 If LI-5011 reaches 90% (LAHH trip):
    - LAHH-5011 trips overhead condenser fans
    - Liquid may carryover to downstream equipment — check naphtha quality

5. LOW LEVEL RESPONSE
5.1 If LI-5011 drops below 20% (LAL):
    a) Check LCV-5011 — should be closing to reduce outflow
    b) Check LCV-5012 — if too much reflux, drum is being emptied
    c) Reduce reflux ratio (close LCV-5012 partially)
    d) Check column operation — if overhead temp too high, less condensation = less liquid to drum

5.2 If LI-5011 reaches 10% (LALL trip):
    - LALL-5011 closes LCV-5012 (stops reflux)
    - Loss of reflux will cause column temperature to rise — monitor C-101 closely
    - If level does not recover: reduce column feed rate

6. RELATED DOCUMENTS
    - INC-2025-003: V-501 overpressure event (April 2025)
    - P&ID-CDU1-005: Atmospheric Column Overhead System
    - API 521: Pressure Relief Systems
"""),

    # ── General SOPs ──
    ("SOP-IM-001", "Incident Investigation and Root Cause Analysis Procedure", "ALL", "General",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-IM-001 | Rev: 05 | Effective: 01-Jan-2025
Title: Incident Investigation and Root Cause Analysis
Applicable to: ALL equipment and process areas
Classification: HSE CRITICAL | Review Cycle: Annual

1. PURPOSE
1.1 Establishes a systematic approach to investigating process safety incidents, equipment failures, and near-misses.
1.2 Ensures organizational learning from incidents to prevent recurrence.
1.3 Complies with OISD-GDN-206 (Incident Investigation Guidelines) and internal HSE Policy.

2. SCOPE AND CLASSIFICATION
2.1 This procedure is triggered by ANY of the following events:
    - Equipment trip (SIS activation)
    - Safety valve lifting
    - Fire, explosion, or gas release
    - Environmental release exceeding permit limits
    - Injury requiring first aid or above
    - Near-miss event (potential for above consequences)
    - Loss of containment (any quantity of hydrocarbon)

2.2 Investigation levels:
    | Level | Criteria                              | Team Size | Due Date  | Approval       |
    |-------|---------------------------------------|-----------|-----------|----------------|
    | 1     | Near-miss, no consequence             | 2 persons | 7 days    | Shift Super.   |
    | 2     | Equipment trip, minor release         | 3-4 persons| 14 days  | Plant Manager  |
    | 3     | Injury, significant release, fire     | 5-8 persons| 30 days  | VP Operations  |
    | 4     | Fatality, major incident              | 8+ persons | 60 days  | CEO/Board      |

3. IMMEDIATE ACTIONS (within 1 hour)
3.1 Ensure scene safety:
    a) Account for all personnel in affected area
    b) Establish exclusion zone if any release or fire
    c) Provide first aid for any injured persons
    d) Activate Emergency Response Plan (ERP) if Level 3 or 4

3.2 Preserve evidence:
    a) DO NOT reset alarms or clear DCS trends
    b) Take screenshots of ALL DCS displays showing affected equipment
    c) Download historian data: 60 minutes before to 30 minutes after event
    d) Photograph physical scene (if safe to access)
    e) Collect samples if relevant (oil, gas, water)
    f) Secure any failed components (do not discard)
    g) Record names and positions of all personnel involved or witnesses

3.3 Initial notification:
    a) Shift Supervisor → Plant Manager → HSE Manager (within 1 hour)
    b) For Level 3/4: VP Operations and Legal department (within 4 hours)
    c) Regulatory notification if required by OISD/PNGRB (within 24 hours for reportable events)

4. INVESTIGATION METHODOLOGY

4.1 Data Collection (within 48 hours):
    a) DCS data: All relevant process variables, alarm logs, SIS event logs
    b) Maintenance records: Last 90 days of work orders on affected equipment
    c) Inspection records: Last inspection reports (NDT, vibration, oil analysis)
    d) Operating logs: Shift handover notes, operator logbook entries
    e) Training records: Operator qualifications and recent training
    f) MOC records: Any recent changes to equipment, process, or procedures
    g) Interviews: Structured interviews with all involved personnel (within 24 hours while memory is fresh)

4.2 Timeline Reconstruction:
    a) Create minute-by-minute timeline from DCS data and operator accounts
    b) Identify the INITIATING EVENT (what started the sequence)
    c) Identify each ESCALATION STEP (what made it worse)
    d) Identify BARRIERS THAT WORKED (what prevented worse outcome)
    e) Identify BARRIERS THAT FAILED (what should have prevented the event)

4.3 Root Cause Analysis — 5-Why Method:
    a) Start with the event: "Equipment X tripped"
    b) Ask "Why?" — identify the immediate cause
    c) Ask "Why?" again — identify the underlying cause
    d) Continue asking "Why?" until you reach a SYSTEMIC ROOT CAUSE
    e) Typically 5 iterations, but may be 3-7 depending on complexity
    f) A good root cause is one where fixing it prevents the ENTIRE chain of events

4.4 Contributing Factors Analysis:
    Evaluate each category:
    - HUMAN: Training gaps, fatigue, procedural compliance, communication failures
    - EQUIPMENT: Maintenance history, design adequacy, age/wear, spare availability
    - PROCESS: Operating outside design limits, feed quality changes, transient operations
    - MANAGEMENT: Resource allocation, competing priorities, procedure currency, organizational learning

5. INVESTIGATION REPORT FORMAT
5.1 Executive Summary (1 page maximum):
    - What happened, when, where
    - Consequences (safety, environmental, financial, reputational)
    - Root cause in one sentence
    - Key corrective actions

5.2 Detailed Report Sections:
    a) Event Description
    b) Timeline Reconstruction (with process data)
    c) Root Cause Analysis (5-Why diagram)
    d) Contributing Factors (categorized)
    e) Barrier Analysis (what worked, what failed)
    f) Similar Past Incidents (internal and industry)
    g) Corrective Actions (immediate, short-term, long-term)
    h) Preventive Actions (systemic improvements)
    i) Appendices (data, photos, interview summaries)

5.3 Action Tracking:
    a) Each action must have: Description, Owner, Due Date, Priority
    b) Actions tracked in MOC/Action Tracking system
    c) Monthly review of open actions by Plant Manager
    d) Actions not closed by due date: escalated to VP Operations

6. LESSONS LEARNED DISTRIBUTION
6.1 Safety Alert: Issued within 48 hours for Level 2+ incidents
6.2 Distributed to: All shifts, all units, contractor safety meetings
6.3 Added to: New employee orientation, refresher training modules
6.4 Annual: Top 10 incidents reviewed in Plant Safety Day

7. RELATED DOCUMENTS
    - ERP-001: Emergency Response Plan
    - SOP-MOC-001: Management of Change
    - OISD-GDN-206: Investigation Guidelines
    - All equipment-specific SOPs referenced in incident
"""),

    ("SOP-SAFE-001", "Permit to Work and Energy Isolation (LOTO) Procedure", "ALL", "General",
     """STANDARD OPERATING PROCEDURE
Document No: SOP-SAFE-001 | Rev: 04 | Effective: 01-Jan-2025
Title: Permit to Work System and Lock Out Tag Out (LOTO)
Classification: SAFETY CRITICAL | Review Cycle: Annual

1. PURPOSE
Ensures all work on plant equipment is performed safely with proper isolation, energy control, and authorization.

2. PERMIT TYPES
    | Permit Type      | Required For                                    | Validity    | Authority Level |
    |------------------|-------------------------------------------------|-------------|-----------------|
    | Cold Work        | Mechanical work, no ignition source             | 12 hours    | Shift Supervisor|
    | Hot Work         | Welding, grinding, flame cutting                | 8 hours     | Plant Manager   |
    | Confined Space   | Vessel entry, tank entry                        | 8 hours     | Plant Manager   |
    | Electrical       | Work on live or de-energized electrical systems | 12 hours    | Shift Supervisor|
    | Excavation       | Digging, trenching near underground services    | 24 hours    | Plant Manager   |
    | Radiography      | X-ray, gamma ray testing                        | Per session | HSE Manager     |

3. LOTO PROCEDURE
3.1 Identification:
    a) Identify ALL energy sources (electrical, mechanical, hydraulic, pneumatic, chemical, thermal, gravity)
    b) Use P&ID to identify isolation points
    c) Verify isolation points with field walkdown

3.2 Notification:
    a) Inform control room operator of planned isolation
    b) Confirm all affected personnel are notified
    c) Ensure no conflicting operations or ongoing activities

3.3 Isolation:
    a) Close isolation valves, open electrical breakers, depressurize, drain
    b) Apply personal lock and tag to EACH isolation point
    c) Each person working on equipment applies their OWN lock
    d) Locks must be individually keyed — NO master keys allowed

3.4 Verification:
    a) TRY to start equipment from DCS — must NOT start
    b) Verify zero energy: check pressure gauges read zero, test for voltage
    c) For vessels: gas-free test with 4-gas detector (O2, LEL, H2S, CO)
    d) Two-person verification: performer AND verifier both sign permit

3.5 Restoration:
    a) Confirm all personnel clear of equipment
    b) Remove locks in REVERSE order of installation
    c) Remove all tools, temporary blinds, and test equipment
    d) Reinstate all safety devices (guards, interlocks)
    e) Notify control room — equipment ready for operation

4. PERMIT EXPIRY AND SHIFT HANDOVER
4.1 All permits EXPIRE at the stated time — work must STOP
4.2 New permit required for next shift — CANNOT be extended verbally
4.3 Shift handover: outgoing shift supervisor must brief incoming on ALL active permits
4.4 Reference: INC-2025-003 where a permit-to-work expired but work continued — contributing factor to overpressure event

5. RELATED DOCUMENTS
    - SOP-IM-001: Incident Investigation
    - OISD-STD-105: Work Permit System
"""),
]

from pyspark.sql.types import StructType, StructField, StringType

sop_schema = StructType([
    StructField("sop_id", StringType()),
    StructField("title", StringType()),
    StructField("equipment_id", StringType()),
    StructField("equipment_type", StringType()),
    StructField("content", StringType()),
])

spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.sops")
df = spark.createDataFrame(sop_data, schema=sop_schema)
df.write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.sops")
print(f"✅ {df.count()} SOPs created")
display(df.select("sop_id", "title", "equipment_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Historical Incident Reports

# COMMAND ----------

incident_data = [
    ("INC-2024-001", "2024-08-15", "C-301", "Compressor", "bearing_degradation",
     "C-301 DE Bearing Failure — Vibration Trip",
     """INCIDENT INVESTIGATION REPORT
Report No: INC-2024-001 | Classification: Level 2
Date of Incident: 15 August 2024, 14:22 IST
Equipment: C-301 Ethylene Cracker Compressor
Location: Cracker Unit, Bay 3
Investigation Team: R. Sharma (Lead), V. Mehta (Mech), S. Patel (Process), K. Gupta (HSE)
Report Date: 22 August 2024

1. EXECUTIVE SUMMARY
C-301 ethylene cracker compressor tripped on high vibration (VI-3011 reached 11.8 mm/s, trip at 11.0) at 14:22 on 15 August 2024. Root cause: Drive-end journal bearing inner race spalling caused by lubricating oil contamination (water ingress through degraded breather cap). The bearing had been in service for 6 months (expected life: 18 months). The cracker unit was shut down for 36 hours for bearing replacement, resulting in estimated production loss of ₹4.2 Crore.

2. EVENT TIMELINE (from DCS historian and vibration monitoring system)
Date/Time          | Event
01 Aug, 08:00      | VI-3011 baseline: 2.4 mm/s (Zone A, normal)
01-08 Aug          | VI-3011 gradually trending from 2.4 to 2.8 mm/s — within normal, not flagged
08 Aug, 10:00      | Monthly oil sample taken — results returned 10 Aug
10 Aug, 14:00      | Oil analysis results: Fe = 42 ppm (normal <30), water = 380 ppm (normal <200)
                    | NOTE: Results were emailed to reliability engineer but not reviewed until 13 Aug
12 Aug, 06:00      | VI-3011 reached 3.5 mm/s — crossed into Zone C (Alert). DCS alarm activated.
12 Aug, 06:15      | Operator acknowledged alarm. Noted in logbook. No further action taken.
12 Aug, 10:00      | Reliability engineer reviewed alarm — scheduled vibration analyst visit for 14 Aug
13 Aug, 08:00      | Reliability engineer reviewed oil analysis (3 days late) — flagged elevated Fe and water
13 Aug, 14:00      | Bearing replacement scheduled for 18 Aug (next planned maintenance window)
14 Aug, 06:00      | VI-3011 reached 5.2 mm/s (Zone C, increasing). TI-3011 at 78°C (above 75°C alert)
14 Aug, 10:00      | Vibration analyst performed spectrum analysis — identified BPFI frequency at 11.9x
                    | Diagnosis: Inner race defect confirmed. Recommended expedited shutdown.
14 Aug, 14:00      | Shutdown moved up from 18 Aug to 16 Aug. Spare bearing ordered (2-day delivery)
14 Aug, 22:00      | VI-3011 reached 7.5 mm/s (Zone D, Danger). XI-3011 oil debris at 55 ppm.
                    | Emergency meeting: Decided to continue overnight and shut down morning of 15 Aug.
15 Aug, 06:00      | VI-3011 at 8.9 mm/s. TI-3011 at 88°C. XI-3011 at 67 ppm. All trending steeply.
15 Aug, 10:00      | Shutdown preparation underway. Spare bearing arrived.
15 Aug, 14:22      | VI-3011 spiked to 11.8 mm/s — AUTOMATIC TRIP activated.
                    | SIS closed suction and discharge block valves. Motor de-energized.
15 Aug, 14:25      | Coastdown vibration signature captured — shows 1x RPM + BPFI + harmonics
15 Aug, 14:30      | Shift supervisor notified all parties. Area secured.
16 Aug, 02:00      | Bearing replacement commenced (allowed 12-hour cooldown)
16 Aug, 18:00      | Bearing replacement completed. Alignment verified.
16 Aug, 22:00      | C-301 restarted. VI-3011: 1.8 mm/s. TI-3011: 58°C. Normal operation restored.

3. ROOT CAUSE ANALYSIS (5-Why)
Why #1: Why did the compressor trip?
    → VI-3011 vibration reached 11.8 mm/s (exceeding 11.0 trip level)

Why #2: Why was vibration high?
    → Drive-end journal bearing inner race spalling (confirmed by post-removal inspection and ferrographic analysis showing fatigue-type wear particles)

Why #3: Why did the bearing inner race spall prematurely (6 months vs 18-month expected life)?
    → Lubricating oil was contaminated with water (380 ppm, limit 200 ppm) which accelerated bearing fatigue

Why #4: Why was the oil contaminated with water?
    → Breather cap on lube oil reservoir was degraded (rubber seal cracked), allowing atmospheric moisture ingress. Monsoon season humidity was 85-95%.

Why #5: Why was the degraded breather cap not identified?
    → Breather cap inspection was not included in the quarterly lube oil system checklist. It was a "check and replace as needed" item during annual turnaround only.

ROOT CAUSE: Inadequate preventive maintenance checklist — breather cap inspection frequency insufficient for monsoon conditions.

4. CONTRIBUTING FACTORS
4.1 HUMAN:
    - Oil analysis results reviewed 3 days late (received 10 Aug, reviewed 13 Aug)
    - Zone C vibration alarm on 12 Aug acknowledged but no immediate action beyond logbook entry
    - Decision to continue running overnight on 14 Aug despite Zone D vibration was risk-accepted without formal risk assessment

4.2 EQUIPMENT:
    - Breather cap seal degradation — not visible without removal and inspection
    - No online oil condition monitoring (only monthly lab sampling)

4.3 MANAGEMENT:
    - Maintenance scheduling: 5-day gap between failure detection (13 Aug) and planned repair (18 Aug)
    - Spare bearing was not stocked locally — 2-day delivery required from central warehouse
    - Alert alarm at 7.0 mm/s set per ISO 10816 default — may be too high for this critical machine

5. CORRECTIVE ACTIONS
    | # | Action                                              | Owner          | Due Date   | Priority |
    |---|-----------------------------------------------------|----------------|------------|----------|
    | 1 | Replace breather cap with desiccant type             | Mech Maint     | 20 Aug 24  | Immediate|
    | 2 | Add breather cap inspection to monthly lube checklist| Reliability    | 01 Sep 24  | High     |
    | 3 | Stock DE and NDE spare bearings locally              | Warehouse      | 01 Sep 24  | High     |
    | 4 | Reduce alert threshold from 7.0 to 5.0 mm/s         | Instrument     | 01 Sep 24  | High     |
    | 5 | Implement automated vibration+oil+temp correlation   | Reliability    | 01 Dec 24  | Medium   |
    | 6 | Oil analysis review SLA: within 24 hours of receipt  | Reliability    | 01 Sep 24  | High     |
    | 7 | Install online oil condition monitor (moisture+debris)| Mech Maint    | 01 Mar 25  | Medium   |

6. SIMILAR PAST INCIDENTS
    - No similar incident at this site in past 5 years
    - Industry: SKF Application Note AN-2019-045 — "Water Contamination in Compressor Bearings"
    - Industry: API 613 Appendix — Recommended lube oil monitoring practices

7. COST IMPACT
    - Production loss (36 hours): ₹4.2 Crore
    - Bearing replacement (parts + labor): ₹3.8 Lakhs
    - Investigation cost: ₹0.5 Lakhs
    - Total: ₹4.24 Crore
"""),

    ("INC-2024-002", "2024-06-22", "F-101", "Furnace", "high_temp",
     "F-101 Furnace Trip — Progressive Tube Coking",
     """INCIDENT INVESTIGATION REPORT
Report No: INC-2024-002 | Classification: Level 2
Date: 22 June 2024, 09:45 IST
Equipment: F-101 CDU1 Fired Heater
Investigation Team: S. Patel (Lead), R. Sharma (Process), A. Kumar (Operations)

1. EXECUTIVE SUMMARY
F-101 tripped on TAHH at 893°C (trip at 892°C) at 09:45. Root cause: progressive coking on tube pass 3 over 3 weeks due to heavy crude blend with 7.2% asphaltene content (limit: 5%). The coking reduced internal heat transfer, causing tube metal to overheat. Decoking required 48 hours, resulting in ₹3.2 Crore production loss.

2. TIMELINE
01-15 Jun    | TI-1042 baseline stable at 845°C. Normal operations.
16 Jun       | Crude blend changed to include 30% heavy crude (Maya grade). Asphaltene content 7.2%.
16-19 Jun    | TI-1042 trending up: 845 → 855 → 862 → 870°C. Rate: ~3°C/day.
             | No alarm triggered (TAH at 880°C). Trend not flagged in shift handover notes.
19 Jun 10:00 | TI-1042 reached 870°C. Operator noted in logbook: "tube temp rising, monitoring."
20 Jun       | TI-1042 at 875°C. AI-1042 (O2) still normal at 2.8%. Fuel gas flow unchanged.
             | Process engineer reviewed — suspected coking. Recommended reducing heavy crude ratio.
21 Jun       | Crude blend adjusted to 20% heavy crude. TI-1042 at 878°C (still rising despite blend change — coke already deposited).
22 Jun 09:30 | TI-1042 hit 880°C — TAH alarm activated. Operator reduced fuel by 5% per SOP-FH-002.
22 Jun 09:38 | TI-1042 at 886°C — continuing to rise despite fuel reduction.
22 Jun 09:42 | Operator reduced fuel by additional 10% (total 15% reduction). Shift supervisor on scene.
22 Jun 09:45 | TI-1042 reached 893°C — TAHH trip. XV-1041 closed automatically. Furnace shutdown.
22 Jun 10:00 | Post-trip monitoring: tube temps declining as expected. No tube damage confirmed by UT inspection 24 hours later.
23-24 Jun    | Steam-air decoking procedure performed per SOP-FH-005.
25 Jun 02:00 | F-101 restarted. TI-1042 baseline restored to 838°C (improved due to clean tubes).

3. ROOT CAUSE (5-Why)
Why tripped? → TI-1042 exceeded 892°C (TAHH trip)
Why high temp? → Reduced heat transfer through tube wall due to internal coke deposit
Why coke formed? → Heavy crude with 7.2% asphaltene content processed for 6 days
Why was high-asphaltene crude processed? → Crude blend optimization did not have asphaltene limit as a constraint
Why no constraint? → Previous incident-free operation with up to 6% asphaltene — 5% limit not formally documented

ROOT CAUSE: No formal crude quality limit for asphaltene content in furnace operating window.

4. CORRECTIVE ACTIONS
    | # | Action                                                | Owner       | Due Date  |
    |---|-------------------------------------------------------|-------------|-----------|
    | 1 | Establish max 5% asphaltene limit in crude blending   | Process Eng | 01 Jul 24 |
    | 2 | Add pre-alarm at 865°C (10°C before TAH)              | Instrument  | 01 Jul 24 |
    | 3 | 6-monthly tube inspection using intelligent pigging    | Inspection  | 01 Dec 24 |
    | 4 | Daily shift handover must include tube temp trend      | Operations  | Immediate |
    | 5 | Inject anti-coking additive when asphaltene >3%       | Process Eng | 01 Sep 24 |

5. COST: ₹3.2 Crore (48-hour production loss) + ₹0.15 Crore (decoking chemicals and labor)
"""),

    ("INC-2024-003", "2024-09-10", "F-101", "Furnace", "pressure_surge",
     "F-101 Fuel Gas Regulator Drift — Near Miss",
     """INCIDENT INVESTIGATION REPORT
Report No: INC-2024-003 | Classification: Level 1 (Near Miss)
Date: 10 September 2024, 10:15-10:35 IST
Equipment: F-101 CDU1 Fired Heater — Fuel Gas Pressure Control Valve PCV-1041

1. EXECUTIVE SUMMARY
Fuel gas pressure regulator PCV-1041 drifted from setpoint of 2.0 barg to 2.6 barg over 20 minutes, causing rich combustion (O2 dropped to 1.8%) and tube temperature rise. Operator intervention at 10:28 prevented trip. Near-miss — no production loss. Root cause: PCV-1041 diaphragm wear, overdue calibration (14 months vs 12-month schedule).

2. TIMELINE
10:15 | PI-1041 started rising from 2.0 to 2.15 barg. No alarm yet.
10:18 | PI-1041 at 2.2 barg. AI-1042 (O2) dropped from 2.8% to 2.4%.
10:20 | PI-1041 at 2.3 barg. AI-1042 at 2.0%. TI-1042 starting to respond.
10:22 | PI-1041 at 2.35 barg. TI-1042 rising at 1.5°C/min (normally stable).
10:25 | PI-1041 at 2.45 barg. AI-1042 at 1.8% (below 2.0% low alarm — ALARM activated).
10:28 | Operator noticed O2 alarm and PI-1041 trend. Switched fuel gas to manual control.
10:30 | Operator manually reduced fuel gas pressure to 2.0 barg.
10:32 | AI-1042 recovering to 2.3%. TI-1042 had risen to 868°C but now declining.
10:35 | Situation stabilized. No trip, no TAH alarm.

3. ROOT CAUSE
PCV-1041 diaphragm had developed a small tear, causing gradual loss of control signal. Last calibration: July 2023 (14 months ago). Calibration interval: 12 months. Overdue by 2 months.

4. CORRECTIVE ACTIONS
    | # | Action                                                  | Status    |
    |---|--------------------------------------------------------|-----------|
    | 1 | Replace PCV-1041 diaphragm, recalibrate                | Completed |
    | 2 | Add PCV-1041 to critical instrument calibration schedule| Completed |
    | 3 | Install auto fuel-air ratio trim on F-101               | Q4 2024   |
    | 4 | Overdue calibration audit for all SIL-rated instruments | Q3 2024   |

5. KEY LEARNING
Operator response time was excellent (3 minutes from alarm to corrective action). However, if this had occurred at night shift with fewer experienced operators, the outcome could have been worse. Auto fuel-air ratio trim would have compensated automatically without operator intervention.
"""),

    ("INC-2025-001", "2025-03-05", "E-201", "HeatExchanger", "fouling",
     "E-201 Severe Fouling — CDU Throughput Reduction",
     """INCIDENT INVESTIGATION REPORT
Report No: INC-2025-001 | Classification: Level 2
Date: 05 March 2025
Equipment: E-201 Naphtha-Crude Heat Exchanger

1. EXECUTIVE SUMMARY
E-201 approach temperature reached 28°C (normal: 8-15°C, alarm: 22°C) due to accelerated fouling from winter crude blend with high wax content. Cleaning was deferred 3 times due to production pressure. CDU throughput reduced by 5% for 4 weeks before emergency cleaning was authorized. Financial impact: ₹1.8 Crore in lost throughput.

2. TIMELINE
15 Jan       | Approach temp 12°C. Normal. Winter crude blend introduced (high wax content).
01 Feb       | Approach temp 16°C. Fouling rate: ~1.5°C/week (higher than expected 0.5°C/week).
05 Feb       | Reliability engineer flagged accelerated fouling. Recommended cleaning by end Feb.
10 Feb       | Plant manager deferred cleaning: "Production target takes priority this month."
15 Feb       | Approach temp 20°C. Crossed PLANNED cleaning trigger (18°C).
20 Feb       | Approach temp 21°C. Cleaning re-requested. Deferred again: "After monthly ship loading."
01 Mar       | Approach temp 25°C. CDU throughput reduced by 5% to manage preheat limitation.
03 Mar       | Approach temp 27°C. Cleaning re-requested as URGENT. Approved for 06-07 Mar.
05 Mar       | Approach temp 28°C. Approaching trip level (30°C). PDI-2011 at 1.6 bar (alarm 1.5).
06-07 Mar    | Chemical CIP cleaning performed. Approach temp restored to 10°C.

3. ROOT CAUSE
No formal escalation procedure for deferred maintenance on fouling-critical exchangers. The cleaning was deferred three times based on verbal decisions without documented risk assessment.

4. CORRECTIVE ACTIONS
    | # | Action                                                  | Status     |
    |---|--------------------------------------------------------|------------|
    | 1 | Cleaning schedule: 6-monthly during winter operation    | Implemented|
    | 2 | Anti-foulant injection installed at E-201 tube inlet    | Implemented|
    | 3 | Approach temp trending alarm added at 18°C              | Implemented|
    | 4 | Cleaning deferral requires Plant Manager written risk   | Implemented|
    |   | assessment (cannot be deferred verbally)                |            |
    | 5 | Throughput loss tracking linked to exchanger fouling KPI | Q2 2025    |

5. COST: ₹1.8 Crore (throughput loss) + ₹0.08 Crore (cleaning) = ₹1.88 Crore total
"""),

    ("INC-2025-002", "2025-01-20", "P-401", "Pump", "seal_leak",
     "P-401 Mechanical Seal Failure — Emergency Switchover",
     """INCIDENT INVESTIGATION REPORT
Report No: INC-2025-002 | Classification: Level 2
Date: 20 January 2025, 06:15 IST
Equipment: P-401A Crude Charge Pump

1. EXECUTIVE SUMMARY
P-401A mechanical seal failed catastrophically, causing heavy crude oil leak. Emergency switchover to P-401B completed in 8 minutes. No injuries, no fire (area gas detectors did not reach LEL). Root cause: seal face erosion from particulate contamination in crude, exacerbated by partially blocked seal flush filter. Filter DP had been above alarm for 2 weeks without action.

2. TIMELINE
10 Jan       | PI-4012 (seal pressure) at 2.5 barg. Normal. PDAH-4012 (filter DP) at 0.35 bar (above 0.3 alert).
12 Jan       | Operator noted filter DP alarm in logbook. No action taken — "not critical."
14 Jan       | PI-4012 declined to 2.2 barg. VI-4011 at 2.5 mm/s (slightly above 2.0 baseline).
15 Jan       | Filter DP at 0.45 bar. Still no action on filter cleaning.
17 Jan       | PI-4012 at 2.0 barg. Seal replacement planned for 25 Jan (next maintenance window).
18 Jan       | PI-4012 at 1.7 barg. Level 2 response per SOP-PM-001. P-401B test run successful.
20 Jan 06:15 | PI-4012 dropped rapidly to 0.8 barg. Visible crude leak at seal gland.
20 Jan 06:17 | Operator initiated switchover — started P-401B.
20 Jan 06:18 | P-401B at pressure. Began opening B discharge valve.
20 Jan 06:20 | P-401A discharge valve closing.
20 Jan 06:23 | P-401A tripped. Suction valve closed. Leak contained by isolation.
20 Jan 06:25 | Area checked — no LEL reading above 10%. Area declared safe.
20 Jan 08:00 | P-401A seal replacement commenced (emergency work pack).
20 Jan 18:00 | P-401A back in service as standby.

3. ROOT CAUSE (5-Why)
Why seal failed? → Seal face eroded by abrasive particles
Why particles reached seal? → Seal flush filter was partially blocked (DP 0.45 bar vs 0.3 limit)
Why was filter not cleaned? → Filter DP alarm was treated as "non-critical" by operators for 10 days
Why was alarm treated as non-critical? → No escalation procedure for sustained filter DP alarm
Why no escalation procedure? → Seal flush system not classified as safety-critical in alarm rationalization

ROOT CAUSE: Seal flush filter DP alarm classified too low in alarm priority — should be HIGH priority for hydrocarbon pumps.

4. CORRECTIVE ACTIONS
    | # | Action                                          | Status     |
    |---|-------------------------------------------------|------------|
    | 1 | Upgrade PDAH-4012 from LOW to HIGH priority     | Completed  |
    | 2 | Auto-escalation: if DP alarm >48 hours, notify  | Completed  |
    |   | shift supervisor automatically                  |            |
    | 3 | Seal material upgrade: silicon carbide faces     | Completed  |
    | 4 | Crude strainer installed upstream of P-401       | Q2 2025    |
    | 5 | Monthly seal flush filter inspection added       | Completed  |

5. POSITIVE FINDINGS
    - Switchover to P-401B completed in 8 minutes (target: 10 minutes) — good operator response
    - P-401B was available and tested — standby pump program working as intended
    - No injury, no fire, no environmental release

6. COST: ₹0.12 Crore (seal + labor + cleanup) — no production loss (successful switchover)
"""),

    ("INC-2025-003", "2025-04-01", "V-501", "Vessel", "overpressure",
     "V-501 Overpressure — Stuck Control Valve",
     """INCIDENT INVESTIGATION REPORT
Report No: INC-2025-003 | Classification: Level 1 (Near Miss)
Date: 01 April 2025, 14:00-14:45 IST
Equipment: V-501 Atmospheric Column Reflux Drum

1. EXECUTIVE SUMMARY
V-501 pressure rose from 1.5 to 2.8 barg due to LCV-5011 (outlet control valve) stem binding at 30% open. PSV-5011 set at 3.5 barg did not need to lift. Operator identified stuck valve at 14:25 and applied manual override. Root cause: valve packing gland overtightened during routine maintenance 2 weeks prior.

2. TIMELINE
14:00 | PI-5011 at 1.5 barg, LI-5011 at 52%. Normal operation.
14:10 | PI-5011 rising to 1.7 barg. LI-5011 at 58%. LCV-5011 showing 60% signal but actual position feedback reading 30% (DISCREPANCY).
14:15 | PI-5011 at 1.9 barg. LI-5011 at 65%. DCS showing LCV-5011 signal increasing (trying to open further) but position not changing.
14:20 | PI-5011 at 2.2 barg. LI-5011 at 72%. Operator received Level High alarm at 70%.
14:25 | Operator checked LCV-5011 on DCS — noticed signal vs position deviation. Switched to manual. Forced valve to 60%.
14:28 | Valve responded to manual override — position moved from 30% to 55%.
14:30 | PI-5011 started declining. LI-5011 at 74% (peak).
14:35 | PI-5011 at 2.0 barg, declining. Level at 68%.
14:45 | PI-5011 at 1.5 barg, LI-5011 at 55%. Normal operation restored.

3. ROOT CAUSE
LCV-5011 packing gland was overtightened during maintenance on 18 March 2025 (WO-3521 — routine valve packing adjustment). The excessive packing compression restricted stem movement, causing the valve to stick at 30% position. The smart positioner detected the deviation and increased signal output, but the mechanical friction was too high.

4. CONTRIBUTING FACTORS
    - Maintenance technician was new (3 months experience) — torque specification for packing gland not clear in work instruction
    - Post-maintenance valve stroke test was performed but only verified FULL OPEN and FULL CLOSED — did not verify intermediate positions
    - Smart positioner deviation alarm was not configured in DCS — position feedback was available but no automatic alert on signal vs position deviation

5. CORRECTIVE ACTIONS
    | # | Action                                                    | Status     |
    |---|----------------------------------------------------------|------------|
    | 1 | Readjust LCV-5011 packing gland torque                   | Completed  |
    | 2 | Full stroke test with intermediate position verification  | Completed  |
    | 3 | Add smart positioner deviation alarm (>5% signal vs       | Implementing|
    |   | position for >60 seconds = alarm)                        |            |
    | 4 | Update valve packing work instruction with torque values  | Completed  |
    | 5 | Monthly partial stroke test for all critical control valves| Q2 2025   |
    | 6 | Mentor assignment for all technicians with <6 months exp. | Completed  |

6. COST: No production loss (operator response prevented escalation). Maintenance cost: negligible.
"""),
]

incident_schema = StructType([
    StructField("incident_id", StringType()),
    StructField("date", StringType()),
    StructField("equipment_id", StringType()),
    StructField("equipment_type", StringType()),
    StructField("fault_type", StringType()),
    StructField("title", StringType()),
    StructField("content", StringType()),
])

spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.incidents")
df_inc = spark.createDataFrame(incident_data, schema=incident_schema)
df_inc.write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.incidents")
print(f"✅ {df_inc.count()} historical incidents created")
display(df_inc.select("incident_id", "date", "equipment_id", "title"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Unified Knowledge Table

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.knowledge_base")
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.knowledge_base AS
SELECT sop_id as doc_id, 'SOP' as doc_type, title, equipment_id, equipment_type, content
FROM {catalog}.{schema}.sops
UNION ALL
SELECT incident_id as doc_id, 'INCIDENT' as doc_type, title, equipment_id, equipment_type, content
FROM {catalog}.{schema}.incidents
""")

spark.sql(f"ALTER TABLE {catalog}.{schema}.knowledge_base SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
cnt = spark.table(f"{catalog}.{schema}.knowledge_base").count()
print(f"✅ Knowledge base: {cnt} documents")
display(spark.sql(f"SELECT doc_id, doc_type, title, equipment_id, length(content) as content_length FROM {catalog}.{schema}.knowledge_base ORDER BY doc_type, doc_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Vector Search Index (Re-sync)

# COMMAND ----------

from databricks.sdk import WorkspaceClient
w = WorkspaceClient()

VS_ENDPOINT = "incident-mgmt-vs"
VS_INDEX = f"{catalog}.{schema}.knowledge_base_index"

# Try to sync existing index, or create new
try:
    w.vector_search_indexes.sync_index(VS_INDEX)
    print(f"✅ Sync triggered for existing index: {VS_INDEX}")
except Exception as e:
    print(f"Index sync failed ({e}), attempting to create...")
    try:
        # Delete and recreate
        try:
            w.vector_search_indexes.delete_index(VS_INDEX)
            print("Deleted old index")
            import time; time.sleep(10)
        except:
            pass
        w.vector_search_indexes.create_index(
            name=VS_INDEX,
            endpoint_name=VS_ENDPOINT,
            primary_key="doc_id",
            index_type="DELTA_SYNC",
            delta_sync_index_spec={
                "source_table": f"{catalog}.{schema}.knowledge_base",
                "pipeline_type": "TRIGGERED",
                "embedding_source_columns": [
                    {"name": "content", "embedding_model_endpoint_name": "databricks-bge-large-en"}
                ],
            },
        )
        print(f"✅ New index created: {VS_INDEX}")
    except Exception as e2:
        print(f"⚠️ Index error: {e2}")

# COMMAND ----------

# Wait for sync
import time
for i in range(30):
    try:
        idx = w.vector_search_indexes.get_index(VS_INDEX)
        if idx.status and idx.status.ready:
            print(f"✅ Index READY — {idx.status.indexed_row_count} documents")
            break
        print(f"⏳ Syncing... {idx.status}")
    except Exception as e:
        print(f"⏳ {e}")
    time.sleep(20)

# COMMAND ----------

# Test
results = w.vector_search_indexes.query_index(
    index_name=VS_INDEX,
    columns=["doc_id", "doc_type", "title", "equipment_id"],
    query_text="furnace tube skin temperature high coking emergency response",
    num_results=5,
)
print("🔍 Test: 'furnace tube skin temperature high coking emergency response'\n")
for r in results.result.data_array:
    print(f"  [{r[1]}] {r[0]} — {r[2]} ({r[3]})")

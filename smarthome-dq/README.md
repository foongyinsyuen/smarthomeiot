# Smart Home IoT Data Quality in MongoDB — SEG2102 Final Assessment

Code, data and results for the report *Improving Data Quality and Consistency in Smart Home IoT Time-Series Data: A Validation-and-Cleaning Ingestion Layer for MongoDB*.

## Contents
| Path | What it is |
|---|---|
| `data/compact_capture.json` | All 2,000 documents of the `SmartHome2you` database (MongoDB Atlas cluster `SmartHome1`), restructured by the group from the public Kaggle "Smart Home Energy Usage Dataset" (https://www.kaggle.com/datasets/prince7489/smart-home-energy-usage-dataset; 500 rows, 100 homes) into four collections; captured 14 Dec 2026, in compact form |
| `data/export/*.json` | The four collections rebuilt as JSON (SensorReadings, EnergyConsumption, Room, Home) |
| `src/reconstruct.py` | Rebuilds the collections and loads them into a MongoDB instance |
| `src/faults.py` | Controlled fault injection (11 fault types) with ground-truth labels |
| `src/pipeline.py` | Ingestion approaches: A baseline, B native `$jsonSchema` + unique index, C VCIL (strict / impute) |
| `src/evaluate.py` | Detection, invalid-stored, completeness, accuracy and throughput metrics |
| `src/experiment.py` | Experiment 1 (quality vs fault rate, 5 seeds) and Experiment 2 (scalability to 50,830 events) |
| `src/audit_design_security.py` | Data-quality audit of the real data, schema-design query benchmark, RBAC test, imputation error |
| `src/figures.py` | Figures used in the report |
| `mongosh/` | The same workflow in MongoDB Shell commands only (steps 1–5), runnable in the MongoDB Compass shell on the test database `SmartHome_Test` |
| `results/` | Raw result files (`quality_runs.json`, `scale_runs.json`, `audit_design_security.json`, summaries, logs) |
| `figures/` | Report figures (PNG) and diagram sources (`.dot`) |

## Verification of the captured data
Checksums matched the live Atlas data exactly: 500 documents per collection; sum Temperature_C = 12,427.3; sum Humidity_% = 27,569.1; sum Light_Lux = 270,848; sum Total_Energy_kWh = 5,465.87; Active motion = 238; sum of Home_ID numbers in Room = 25,302.

## Reproduce
```bash
pip install pymongo matplotlib
# start MongoDB 8.x locally on 127.0.0.1:27017 (and allow the script to start a second mongod on 27018 for the RBAC test)
cd src
python reconstruct.py                 # load the dataset
python experiment.py all              # quality + scalability experiments
python audit_design_security.py       # audit, imputation error, RBAC, schema design
python figures.py
```
`audit_design_security.py` expects the `mongod` binary at `/opt/mongoenv/bin/mongod`; change the path if yours differs.

Environment used for the reported results: 2 vCPU, 8 GB RAM, Ubuntu 24.04, MongoDB 8.3 Community, Python 3.13, PyMongo 4.

## Run the workflow in MongoDB Compass (no Python)
Open the shell in MongoDB Compass (`>_ MONGOSH`) and paste the scripts in order: `step1_copy.js`, `step2_events.js`, `step3_inject_faults.js`, `step4ab_baseline_native.js`, `step4c_vcil.js`, `step5_count_results.js`. They write only to `SmartHome_Test`; `SmartHome2you` is only read. On the 25 experiment streams, steps 4 and 5 reproduce the counts of approaches A, B and C-strict exactly.

**Security note:** do not commit the Atlas connection string or password to this repository.

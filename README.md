<p align="center"><img src="docs/banner.png" alt="RailGuard: catching air leaks on a Porto metro train, live, from its compressor sensors" width="100%"></p>

**Live dashboard:** [railguard-shahad.streamlit.app](https://railguard-shahad.streamlit.app/)

RailGuard is a real-time streaming pipeline for IDS 706 (Duke MIDS, Fall 2026). Sensor readings from a metro train's air compressor flow through Apache Kafka. Three consumers store them, watch for air leaks with a rule, and score them with an anomaly model. A Streamlit dashboard shows the result live.

## The story

Every Porto metro train has an Air Production Unit (APU), a compressor that keeps the air system at pressure for the brakes, doors and suspension. When a pipe or valve starts leaking, the compressor cannot reach pressure, so it keeps pumping without rest and its oil heats up. If nobody notices, the train is pulled out of service for repair.

The question I wanted to answer: **can a streaming system spot that pattern while it is happening, from the sensor data alone?**

In the replay below, the night of 29 May 2020 starts normally. The compressor pumps in short bursts and rests in between. At 23:30 a leak begins. RailGuard's rule flags it at 23:30, the same minute the operator's maintenance report gives as the start of the failure.

![Dashboard during the 29 May air leak](docs/dashboard-status.png)

## Data source

**MetroPT-3** (UCI Machine Learning Repository, [doi:10.24432/C5VW3R](https://doi.org/10.24432/C5VW3R)). Real readings from the APU of one train run by Metro do Porto, February to August 2020: about 1.5 million rows, one roughly every 10 seconds, with 7 analogue sensors (pressures, oil temperature, motor current) and 8 digital signals. The operator's maintenance reports list four air-leak failures, which gives ground truth to test against.

Kind of source: **real data, replayed**. The producer reads the CSV and sends one row at a time with a short delay (5 rows per second by default), as if it were happening now. At that speed a 5-minute demo covers about 4 hours of train time, and from the default start the file lasts about a day and a half of real time. When it ends, the producer starts again from the beginning.

The replay starts at 21:00 on 29 May by default, two and a half hours before a logged leak, so a demo shows normal running first and then the failure.

### The event

Each Kafka message is one reading, sent as JSON:

| Field | Type | Notes |
|---|---|---|
| `event_id` | UUID | unique id |
| `event_time` | timestamp | when the sensor took the reading (train clock, 2020) |
| `ingest_time` | timestamp | when the producer sent it, used to measure pipeline delay |
| `unit_id` | text | `APU-1` |
| `compressor_state` | category | `off`, `offload` (running, not pumping) or `loading` (pumping), derived from motor current and the intake valve signal |
| `tp2`, `tp3`, `h1`, `dv_pressure`, `reservoirs` | float | pressures in bar |
| `oil_temp` | float | °C |
| `motor_current` | float | A |
| `comp`, `dv_electric`, `towers`, `mpg`, `lps`, `pressure_switch`, `oil_level`, `caudal_impulses` | 0/1 | digital signals |

## Architecture

```mermaid
flowchart LR
    CSV[(MetroPT-3 CSV)] --> P[Producer<br/>producer.py]
    P -->|key = unit_id| T[[Kafka topic<br/>railguard.apu.telemetry]]
    T --> S[storage-writer<br/>group railguard-storage]
    T --> H[health-monitor<br/>group railguard-health]
    T --> A[anomaly-detector<br/>group railguard-anomaly]
    S --> R[(apu_readings)]
    H --> HT[(apu_health)]
    H --> AL[(apu_alerts)]
    A --> AN[(apu_anomaly)]
    A --> AL
    H -->|alerts| AT[[Kafka topic<br/>railguard.apu.alerts]]
    A -->|alerts| AT
    R & HT & AL & AN --> D[Streamlit dashboard<br/>Streamlit Community Cloud]
    subgraph Postgres on Supabase
        R
        HT
        AL
        AN
    end
```

Kafka, the producer and the consumers run on my laptop with Docker Compose. The consumers write to Postgres hosted on **Supabase**, and the dashboard is deployed on **Streamlit Community Cloud** and reads from Supabase. That is how a public web page can show data from a pipeline running on a laptop.

## Part by part

### 1. Source and producer
[`producer/producer.py`](producer/producer.py) replays the CSV, builds each event and sends it to Kafka. It starts with one command: `python producer/producer.py`. Options: `--rate` (events per second), `--start` (sensor time to start from), `--dry-run` (print instead of send).

### 2. Kafka
- Topic **`railguard.apu.telemetry`** (3 partitions) for readings, and **`railguard.apu.alerts`** for alerts. Both are created by the `kafka-init` service, and automatic topic creation is turned off so a typo cannot create a new topic.
- **Message key: `unit_id`.** Keying by compressor sends every reading from the same compressor to the same partition, so its readings stay in time order, which the rolling-window logic in the health monitor and the anomaly model depends on.
- Three consumers, each in **its own consumer group**, so each one receives the full stream independently:

| Consumer | Group | Writes to |
|---|---|---|
| `consumers/storage_writer.py` | `railguard-storage` | `apu_readings` |
| `consumers/health_monitor.py` | `railguard-health` | `apu_health`, `apu_alerts`, topic `railguard.apu.alerts` |
| `consumers/anomaly_detector.py` | `railguard-anomaly` | `apu_anomaly`, `apu_alerts`, topic `railguard.apu.alerts` |

The consumers commit their Kafka offsets only after the database transaction has committed. If a consumer crashes in between, Kafka sends that batch again, and the inserts ignore the duplicates (`ON CONFLICT DO NOTHING` on `event_id`). Nothing is lost and nothing is stored twice.

### 3. Database
[`db/schema.sql`](db/schema.sql). `apu_readings` has one column per event field, with no JSON columns. The consumers create the tables on startup, so the same code works on a local Postgres and on Supabase. The row count grows by about 5 rows a second while the producer runs, and the dashboard shows it.

### 4. Stream processing: the air-leak rule
[`consumers/health_monitor.py`](consumers/health_monitor.py) keeps a rolling 10-minute window of readings per compressor. At the end of every minute of train time it writes a health snapshot to `apu_health`: the **duty cycle** (share of the window spent pumping), the share switched off, average pressures, oil temperature, motor current and a status.

| Status | Condition over the last 10 minutes |
|---|---|
| `AIR_LEAK` | pumping at least 80% of the time **and** average oil temperature at least 72 °C |
| `WARNING` | pumping at least 50% of the time |
| `NORMAL` | otherwise |

Once `AIR_LEAK` is raised, it only clears when pumping drops below 50%, so the alert does not flicker on and off around the threshold. Each change into or out of `AIR_LEAK` becomes an alert, stored in `apu_alerts` and published on `railguard.apu.alerts`, where any other service could subscribe to it.

**Where the thresholds come from.** I looked at the four logged failures first. In normal running the compressor usually pumps less than 15% of the time. During every logged leak it pumps close to 100% of the time and the oil climbs to about 75 °C. Adding the oil condition cut false alarms from 23 to 17 over the seven months without missing any failure.

### 5. Dashboard
[`dashboard/app.py`](dashboard/app.py) refreshes itself every 3 seconds (`st.fragment(run_every=...)`). It shows:

- a status panel drawn as a three-lamp rail signal;
- five figures: duty cycle, oil temperature, readings stored, Kafka-to-database delay, leak alerts raised;
- charts of the derived duty cycle with the leak period shaded, the anomaly score, air pressure, oil temperature, and what the compressor was doing in each 10-minute block;
- an event log of alerts.

The visual design is written down in [`DESIGN.md`](DESIGN.md).

![Pressure, oil temperature, compressor state and the event log](docs/dashboard-history.png)

## Bonus: anomaly model compared with the rule

The rule works, but I set its thresholds while looking at the failures. I wanted to know whether a model that **never sees a failure** could find the same leaks.

**Model.** An Isolation Forest ([`model/train.py`](model/train.py)). It learns what ordinary running looks like and scores how unusual each minute is. Every minute is described by rolling 10, 30 and 60-minute windows over the stream: duty cycle, share off, pressures, motor current, pump starts per hour, and the trend of oil temperature and pressure. Comparing the recent past with the longer past is what makes it a sequence model rather than a judgement on one reading. The same feature code ([`model/features.py`](model/features.py)) runs in training and in the live consumer, and I checked that both give identical numbers.

**Training and testing.** Trained on February and March only. Tested on April to August, which the model never saw, against the same four logged failures as the rule. Both are judged the same way: an alert counts after 15 consecutive flagged minutes, it catches a failure if it fires between 6 hours before the logged start and the logged end, and any other alert is a false alarm. (Live, the rule fires as soon as its condition is met, which is why the dashboard shows 23:30 on 29 May; counted the 15-minute way it is 23:43.)

| | Rule | Model |
|---|---|---|
| Logged leaks caught (Apr to Aug) | 4 of 4 | 4 of 4 |
| False alarms (Apr to Aug) | 10 | 17 |
| 18 Apr leak, first alert | 44 min after logged start | 46 min after |
| 29 May leak, first alert | 13 min after | 25 min after |
| 5 Jun leak, first alert | 13 min after | 29 min after |
| 15 Jul leak, first alert | 17 min after | **147 min before** |

On 15 July the model raised its alert at 12:03, about two and a half hours before the maintenance log's 14:30. During that morning the compressor was pumping more and more without stopping, but not yet enough to cross the rule's 80% line.

![15 July 2020: the model flags the leak before the maintenance log](model/artifacts/july15_early_warning.png)

**What I learned getting there**

1. **Seasonal drift.** My first version trained on February alone and flagged most of the summer. Oil runs cooler in winter, and in February this train was barely in service: the compressor was switched off 83% of the time, against about 55% later. The model had learned "normal" from a mostly parked train. Training on February and March, and using the oil temperature *trend* instead of its absolute value, fixed it.
2. **Contaminated training data.** March contains two long stretches of non-stop pumping (11 hours on 12 March, 20 hours on 28–29 March). They look like leaks that were never logged. Left in, they taught the model that a leak is normal, and it caught almost nothing. I removed every hour in which the compressor pumped flat out before training, since a healthy compressor never does that.

**Caveats.** The 15 July early warning is real but marginal: the score sat just under the threshold all morning before crossing it. I made the design choices above (features, cleaning, threshold) after looking at test results, so this is not a fully blind evaluation. The rule's thresholds were also chosen while looking at the failures. The 4 failures are a small sample.

**How they work together.** The rule is stricter and confirms a leak. The model is noisier but can notice one developing before the compressor is pumping flat out. In the dashboard and the event log they appear side by side: the model as an early warning, the rule as the confirmation.

![Anomaly score compared with the rule on 29 May, and the evaluation table](docs/dashboard-model-vs-rule.png)

## How to run it

You need Docker Desktop and Python 3.9 or newer.

```bash
git clone https://github.com/parvxi/railguard.git
cd railguard
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env               # then edit DATABASE_URL (see below)
python scripts/download_data.py    # downloads MetroPT-3 into data/ (about 200 MB, not in git)
python model/train.py              # trains the anomaly model, about 10 seconds
docker compose up -d               # Kafka, Kafka UI (localhost:8080), local Postgres
```

Then run each of these in its own terminal (with the venv active in each):

```bash
python consumers/storage_writer.py
python consumers/health_monitor.py
python consumers/anomaly_detector.py
python producer/producer.py
streamlit run dashboard/app.py
```

The dashboard opens at `http://localhost:8501`. The leak on 29 May arrives about 8 minutes after the producer starts.

**Database.** `.env.example` points `DATABASE_URL` at the local Postgres from Docker Compose (port 5433). To use Supabase, create a project, click **Connect**, choose the **Session pooler** connection string and paste it as `DATABASE_URL`, with `?sslmode=require` at the end. `python scripts/reset_tables.py` empties all four tables before a fresh demo.

**Deploying the dashboard.** On [share.streamlit.io](https://share.streamlit.io), create an app from this repository with main file `dashboard/app.py`, and add the secret below under **Advanced settings → Secrets**:

```toml
DATABASE_URL = "postgresql://postgres.<project-ref>:<password>@<pooler-host>:5432/postgres?sslmode=require"
```

No passwords or keys are committed: `.env` and `.streamlit/secrets.toml` are in `.gitignore`.

## Repository layout

```
producer/producer.py          replay MetroPT-3 into Kafka
consumers/storage_writer.py   Part 3: store every reading
consumers/health_monitor.py   Part 4: rolling window, air-leak rule, alerts
consumers/anomaly_detector.py bonus: anomaly model on the live stream
model/features.py             features shared by training and streaming
model/train.py                train and evaluate the model
model/artifacts/              trained model, evaluation.json, 15 July chart
common/db.py                  database connection and schema setup
db/schema.sql                 the four tables
dashboard/app.py              Streamlit dashboard
scripts/                      download the data, reset the tables
docker-compose.yml            Kafka, Kafka UI, Postgres
DESIGN.md                     dashboard design system
```

## Credits

Data: Veloso, B., Ribeiro, R.P., Gama, J., Pereira, P.M. *The MetroPT dataset for predictive maintenance*, Scientific Data 9, 764 (2022), and the MetroPT-3 dataset on the UCI Machine Learning Repository. Kafka setup follows the IDS 706 in-class Kafka session.

Shahad Baalkhashir, Duke MIDS

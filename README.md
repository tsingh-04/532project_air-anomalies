# Real-Time Air Quality Anomaly Detection: A Performance Study of Kafka and Flink

Historical PurpleAir PM2.5 readings are replayed into **Apache Kafka** at configurable rates. **Apache Flink** computes rolling averages, rolling maximums, and reading-to-reading changes for each sensor, and flags threshold-based anomalies. We measure throughput and end-to-end latency across input rates and Flink parallelism settings.

```
CSV of readings ──> replay_producer.py ──> Kafka topic: aq-readings ──> Flink job ──> aq-anomalies
                    (rate, key=sensor_id)      (N partitions)            (parallelism P)
```

## Repository layout

```
.
├── docker-compose.yml      Kafka, Kafka UI, Flink JobManager + TaskManager
├── data_prep/             PurpleAir download + cleaning              
├── producer/               Kafka replay producer + topic checker     
├── tests/                  Unit tests + Kafka end-to-end test
├── flink/
│   ├── Dockerfile          Flink 1.18 + PyFlink + Kafka connector
│   └── jobs/               Flink streaming jobs                      
├── analysis/               Measurements, experiments, charts         
└── data/                   Data notes (the downloaded data itself is git-ignored)
```

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (give it at least 4 GB of memory).
  On a Mac where you have no admin rights, run `bash setup_mac_no_sudo.sh` instead: it installs
  Docker through Colima in your home folder, with no sudo or Homebrew needed
- Python 3.10+
- Git

## Quick start

```bash
# 1. Start Kafka + Flink (the first build downloads ~1 GB and takes a few minutes)
docker compose up -d --build

# 2. Check that it's running
docker compose ps                    # kafka-init should show "Exited (0)", everything else "running"
docker compose logs kafka-init       # should list topics aq-readings and aq-anomalies

# 3. Install the producer's dependencies (a virtual environment is recommended)
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r producer/requirements.txt

# 4. Start the Flink smoke-test job (reads Kafka and prints)
docker compose exec jobmanager flink run -d -py /opt/flink/jobs/smoke_test.py

# 5. Send some real readings (download and clean them first, see data/README.md)
python producer/replay_producer.py --file data/processed/readings.csv --rate 50 --limit 500

# 6. Confirm Flink received it
docker compose logs --tail 20 taskmanager
```

| UI | URL |
|---|---|
| Flink dashboard (jobs, parallelism, throughput) | http://localhost:8081 |
| Kafka UI (topics, partitions, messages) | http://localhost:8080 |

Stop everything with `docker compose down`. To also wipe Kafka's data, use `docker compose down -v`.

## Data and the replay producer

1. `data_prep/` downloads PurpleAir data and cleans it into `data/processed/readings.csv`
   (see [data/README.md](data/README.md)).
2. `producer/replay_producer.py` sends those readings to Kafka in time order at a set rate.
3. `producer/verify_topic.py` reads them back and checks nothing was dropped or reordered.

### Message format (topic `aq-readings`)

The key is `sensor_id`, so each sensor's readings go to one partition and stay in order.
The value is JSON:

```json
{"sensor_id": "pa_3642", "event_time": "2023-06-01T00:00:00Z", "pm25": 9.42,
 "latitude": 42.38, "longitude": -71.10, "seq": 0, "run_id": 1796624620435, "produce_ts_ms": 1796624620436}
```

- `event_time`: when the reading was taken (UTC). Use it as Flink's event time.
- `pm25`: PM2.5 in µg/m³, the average of the sensor's A and B channels.
- `seq`: counts 0, 1, 2, ... for each sensor, so missing readings are easy to spot.
- `run_id`: which producer run sent the message.
- `produce_ts_ms`: when the producer sent it. **Latency = output time − `produce_ts_ms`**.

### Running the producer

```bash
# experiment rates: low = 500, medium = 2,000, high = 8,000 messages/second
python producer/replay_producer.py --file data/processed/readings.csv --preset high --limit 80000 --loop \
    --spread-sensors 4 --rate-log analysis/results/high_rate.csv --stats-out analysis/results/high.json

# check that run: prints PASS or FAIL
python producer/verify_topic.py --stats analysis/results/high.json
```

Other options: `--rate N` for any rate (0 = as fast as possible), `--spread-sensors N` to use
all N partitions (see below), `--dry-run` to print messages instead of sending.

### Tests

```bash
python -m unittest discover tests
```

These cover the cleaning rules, sensor-ID keys and sequence numbers, the rate presets, rate
accuracy, and the drop/order checker. If Kafka is running (`docker compose up -d kafka kafka-init`),
and `data/processed/readings.csv` exists, one more test sends real readings through Kafka and
checks they arrive complete and in order. The unit tests use a few hand-written rows (for example,
a negative PM2.5 value) to check each cleaning rule; there is no generated dataset.

### Spreading sensors over partitions

Only 9 sensors survived cleaning. Kafka hashes the key to pick a partition, and with so few
keys that leaves partitions empty: in our runs all 9 sensors landed on just 2 of the 4
partitions, with 67% of the messages on one of them. Flink's parallelism is capped by the
number of partitions that actually carry data, so that would limit the parallelism experiment
to 2. `--spread-sensors 4` assigns the sensors evenly across the 4 partitions instead. Each
sensor still goes to exactly one partition, so per-sensor order is unchanged.

### Results so far

The replay producer was measured at three input rates against the 4-partition `aq-readings`
topic, using the real PurpleAir data (9 sensors). Each run lasted 30 seconds.

![Producer send rate: target vs. actual](analysis/results/send_rate.png)

| Preset | Target (msg/s) | Actual (msg/s) | Error | Messages sent | Failed | Partitions used | Order / drop check |
|---|---|---|---|---|---|---|---|
| low | 500 | 500.0 | +0.00% | 15,000 | 0 | 4 of 4 | PASS |
| medium | 2,000 | 2,000.0 | +0.00% | 60,000 | 0 | 4 of 4 | PASS |
| high | 8,000 | 8,000.0 | +0.00% | 240,000 | 0 | 4 of 4 | PASS |

**What the results show**
- The producer reached every target rate with no failed messages, so ingestion is not
  the bottleneck up to 8,000 msg/s.
- The checker found no drops, no duplicates and no reordering. Keying by `sensor_id`
  kept each sensor's readings in order within a single partition.
- Load across partitions is uneven because 9 sensors cannot divide evenly over 4
  partitions: partition 0 received about 33% of messages and the others about 22% each.
  This may affect the Flink parallelism results.

These results measure the producer only. Flink throughput and end-to-end latency are
reported in the sections below.

**Reproduce:** `bash analysis/run_experiments.sh` (needs Docker running; about 2-3 minutes
once the images are pulled). It writes the table to `analysis/results/results_table.md`.
Re-run it on the machine used for the final experiments, since absolute numbers depend
on hardware.

## Experiment knobs

- **Input rate:** the producer's `--preset low|medium|high`, or `--rate`
- **Kafka partitions:** `INPUT_PARTITIONS=8 docker compose up -d` (default 4; run `docker compose down -v` first if you want fewer partitions). Pass the same number to the producer's `--spread-sensors` so every partition gets data
- **Flink parallelism:** `flink run -p 4 ...` (the TaskManager has 4 slots; raise `taskmanager.numberOfTaskSlots` in `docker-compose.yml` to go higher)

## Team Git workflow

1. Never commit directly to `main`. Create a branch for each piece of work:
   `git checkout -b producer-rate-limit`
2. Commit and push the branch, then open a Pull Request on GitHub. Ask someone to review it, then merge.
3. Pull often so you stay current: `git checkout main && git pull`
4. Keep to your own folders where possible to avoid merge conflicts.
5. Don't commit datasets, API keys, or `.env` files.

## Troubleshooting

- **Producer can't connect:** use `localhost:9094` from your laptop. Inside Docker (Flink), the address is `kafka:9092`.
- **Port already in use:** something else is using 8080, 8081, or 9094. Stop it, or change the left-hand port number in `docker-compose.yml`.
- **Flink image build fails on `pip install apache-flink`:** usually a network problem. Retry with `docker compose build --no-cache jobmanager`. The Dockerfile builds natively on Apple Silicon (it installs the compiler and JDK headers PyFlink needs there). Avoid `platform: linux/amd64`: Flink would then run under x86 emulation, which distorts throughput and latency measurements.
- **`flink run -d -py .../smoke_test.py` never returns:** the job is running (check http://localhost:8081); the script ends with `.wait()`, which keeps the client waiting. Press Ctrl+C; the job keeps running.
- **`CERTIFICATE_VERIFY_FAILED` when downloading PurpleAir data on a Mac:** the python.org installer ships without CA certificates. Run `pip install certifi` in your venv, then `export SSL_CERT_FILE=$(python -m certifi)` before the `data_prep` scripts.
- **"No API key found" although `.env` exists:** the file must be named `.env` and contain `PURPLEAIR_API_KEY=your-key`, not the key alone.
- **`Connect to ipv6#[::1]:9094 failed` messages with Colima:** harmless. Colima forwards the port over IPv4 only, and the Kafka client falls back to it.

## Team

| Role | Owner |
|---|---|
| Performance evaluation & analysis | Shivansh |
| Flink stream processing | Maria |
| Data ingestion, Kafka, Docker environment | Tisya|

## AI use

Claude (Anthropic) was used as a coding assistant to do the following:

- Setting up and organizing the project files and directory structure.
- Assisting with PurpleAir API requests and historical data retrieval.
- Refining data preprocessing and cleaning scripts.
- Debugging implementation and configuration issues.
- Debugging and fixing the throughput measurement script (`analysis/measure_throughput.py`): Kafka partition assignment, per-topic timing of the rate calculation, and the output format.
- Setting up Docker on a Mac without admin rights (`setup_mac_no_sudo.sh`) and fixing the Flink Dockerfile so it builds on Apple Silicon.
- Developing unit tests and message correctness verification scripts.
- Creating performance experiment scripts, results tables, and visualizations.
- Writing the experiment runner (`analysis/run_grid.py`) and the results analysis and charts (`analysis/analyze_results.py`), at Shivansh's request.
- Improving code readability.
- Drafting and revising README documentation.

Everything produced was reviewed, ran, tested, and verified.  

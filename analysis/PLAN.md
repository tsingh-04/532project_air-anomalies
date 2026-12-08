# Performance evaluation plan (Shivansh)

Status as of 2026-12-08: what is done, what is left, and why each step is done this way.

**About AI use:** the main README says AI was used for setup, Docker, tests, comments and
documentation, not to write the project's main code. The measurement and analysis code
(`passthrough.py`, `measure_latency.py`, `measure_throughput.py`, the experiment runner, the
analysis) is Shivansh's to write. AI help on these is limited to the README's categories:
reviewing, testing, comments, debugging, and Docker/setup work. `measure_throughput.py` was
written by Shivansh; AI debugged and fixed it on 2026-12-08. At Shivansh's request on
2026-12-08, AI also wrote the experiment runner (`run_grid.py`) and the analysis
(`analyze_results.py`). Both are listed in the README's "AI use" section; keep it in step.

---

## Resume here

**State at end of 2026-12-08:** steps 4, 5 (runner) and 6 (analysis script) are written and
tested; the grids were started but **not finished** (lab machine had to be left). Next:

1. Run the grids (~2 h unattended, keep the Mac idle meanwhile):
   ```bash
   python analysis/run_grid.py --experiment passthrough_latency --mode latency \
       --rates 500 2000 8000 --parallelism 1 2 4 --repeats 3
   python analysis/run_grid.py --experiment passthrough_throughput --mode throughput \
       --rates 50000 100000 150000 200000 250000 --parallelism 1 2 4 --repeats 3
   ```
   `--skip-existing` resumes a grid that stopped partway. Results: `analysis/results/raw/`.
2. `python analysis/analyze_results.py` -> `analysis/results/summary/` (tables + charts).
   Look at the charts, check the definitions (top of `analyze_results.py`) are ones you'll
   defend, then `git add -f analysis/results/summary`.
3. Record the findings here, write up step 7, then message Maria (bugs listed below).

**Partial grid, 2026-12-08** (4 of 27 latency runs, then the machine had to be left; summary
in `analysis/results/partial_2026-12-08/`): p50 7.1 / 4.9 / 4.6 ms at 500 / 2,000 / 8,000 msg/s
(p=1), p99 8.0–8.8 ms, all PASS. Latency is *lower* at higher rates: worth explaining in the
write-up (likely batching: the producer's `linger.ms` is 5, and at low rates a batch waits for
it to expire). One repeat only; rerun the full grid.

**Before measuring on any machine:** check `lsof -nP -iTCP:9094 -sTCP:LISTEN` shows only ONE
`ssh` process from today. On 2026-12-08 a Colima VM from the previous day was still running
(its files deleted, the VM not stopped) and held ports 8081/9094, so every test went to the
old VM while two VMs shared the CPUs. Fix: stop the old VM's processes, `colima start`.

**Progress:** a bit under half done. Setup and the measurement foundation are finished. Left:
roughly 15–20 hours of your own work, plus about 4 hours of experiments that run unattended.

| # | Task | Status | Your effort | Machine time |
|---|---|---|---|---|
| — | Environment, data, tests | Done | | |
| 2 | Producer baseline | Done; re-run 2026-12-08 on the clean stack (`analysis/results/baseline_2026-12-08/`) | | |
| 1 | Pass-through Flink job | Done (`flink/jobs/passthrough.py`) | | |
| 3 | Latency consumer | Done (`analysis/measure_latency.py`) | | |
| 4 | `measure_throughput.py` | Done (`analysis/measure_throughput.py`) | | |
| 5 | Experiment runner | Done (`analysis/run_grid.py`, smoke-tested) | | |
| 5b | Full grid on the pass-through job | **Next**: started, not finished | | ~2 h |
| 5c | Full grid on Maria's job | **Blocked**: her job exists but has bugs (see "Changes from teammates") | ~30 min | ~2 h |
| 6 | Analysis and charts | Script done (`analysis/analyze_results.py`); run it on the grid | | |
| 7 | Write-up | To do | ~3–5 h | |

**To pick up again:**
```bash
cd ~/532project_air-anomalies
export PATH="$HOME/.local/lima/bin:$HOME/.local/bin:$PATH"   # if not in ~/.bash_profile yet
colima start && docker compose up -d                         # if stopped or after a reboot
source .venv/bin/activate
python -m unittest discover tests                            # should print OK
# the pass-through job must be running for steps 4-5; check http://localhost:8081
# if it isn't (e.g. after a restart):
docker compose exec -T jobmanager flink run -d -p 2 -py /opt/flink/jobs/passthrough.py
```

### Changes from teammates (checked 2026-12-08)

**`main` merged into this branch on 2026-12-08** (Tisya's producer results). Effects on this plan:
- `.gitignore` now ignores all of `analysis/results/`. Files already committed (the
  `baseline/` folder) stay tracked, but **any new result must be added with `git add -f`**.
  This also covers the old housekeeping item for `analysis/results/raw/`.
- `analysis/run_experiments.sh` and `make_results.py` are Tisya's producer-only rate runs
  (they write `analysis/results/{low,medium,high}.*`). Don't overwrite them: name the step 5
  runner something else, e.g. `analysis/run_grid.py`.
- The README's "AI use" list was rewritten on `main`; the merge kept her list and added the
  no-admin Docker / ARM Dockerfile item.

**Maria's job is on `origin/marsof02/flink`, not merged.** Java (`flink/java/`, built with
Maven into `airquality-0.1.jar`), started with the argument `kafka`. It writes every window
result to `aq-anomalies` with `is_anomaly`, so the "how many samples" question in step 1 is
settled. Before step 5c can run, tell her:
- **Bug, blocks latency measurement:** `ReadingParser.parseKafka` reads `seq`, `run_id` and
  `produce_ts_ms` but never calls `setSeq`/`setRunId`/`setProduceTsMs`, so every output has
  `produce_ts_ms: 0` and `measure_latency.py` rejects all of them as bad messages.
- **Bug:** `statsToKafkaJson` writes `"pa_" + sensorId`, but `sensor_id` already starts with
  `pa_`, giving `pa_pa_3642`.
- **Starts from the earliest offset** with a fixed group id, so each run re-reads all old
  data. The pass-through job uses the latest offset; hers should too (or the runner must
  `down -v` between runs).
- **Windows:** sliding event-time windows (30 min, slide 10 min), 1 min out-of-orderness.
  Each reading is in 3 windows; results appear only when the watermark passes the window
  end, so latency includes window wait (report it separately, see step 1). The watermark
  needs every source partition to advance: at parallelism above the number of partitions
  with data, idle subtasks can stall it (consider `withIdleness`).
- **No checkpointing**, same as the pass-through: like for like.
- Her `flink/Dockerfile` adds `COPY java/target/airquality-0.1.jar`, so the image build fails
  unless the jar is built first (`mvn package` in `flink/java`). Her compose change mounts
  `flink/java/target` at `/opt/flink/java-jars`.

### Starting on a fresh machine

The 2026-12-07 lab machine was erased afterwards. Only git survives; the API key, data, venv and
Docker VM must be recreated. On a new Mac without admin rights (Apple Silicon):

```bash
git clone https://github.com/tsingh-04/532project_air-anomalies.git
cd 532project_air-anomalies
git checkout shivansh/setup-and-plan
git config user.name "serial-optimizer"
git config user.email "333531676+serial-optimizer@users.noreply.github.com"

bash setup_mac_no_sudo.sh                        # Docker via Colima, no sudo (~2 min + VM start)
export PATH="$HOME/.local/lima/bin:$HOME/.local/bin:$PATH"   # also add to ~/.bash_profile

python3 -m venv .venv && source .venv/bin/activate
pip install -r producer/requirements.txt certifi

# API key: the file must be named .env and contain the variable name, not just the key
echo "PURPLEAIR_API_KEY=<your read key>" > .env

# Data: restore the backup (aq-data-backup.tar.gz, 1.2 MB, from the repo root)...
tar -xzf /path/to/aq-data-backup.tar.gz
# ...or re-download (about 291k API points; see data/README.md):
#   export SSL_CERT_FILE=$(python -m certifi)   # python.org Python has no CA certificates
#   then run the data/README.md steps

docker compose up -d --build                     # first build ~5-10 min
python -m unittest discover tests                # 14 tests, OK
docker compose exec -T jobmanager flink run -d -p 2 -py /opt/flink/jobs/passthrough.py
```

On an Intel Mac or Linux, install Docker another way and skip `setup_mac_no_sudo.sh`.
Re-run the producer baseline (step 2) on any new machine before comparing numbers: every
result in this file was measured on the M2 Max lab Mac.

---

## Done

| What | Result | Why it was needed |
|---|---|---|
| Docker without admin rights | Colima VM with 6 CPUs and 8 GB, set up by `setup_mac_no_sudo.sh` | The lab Mac has no sudo, so Docker Desktop can't be installed. Colima runs Docker in a user-space VM using macOS's built-in virtualization. |
| Flink image builds on Apple Silicon | `flink/Dockerfile` installs a compiler and the JDK headers for the PyFlink install step | PyFlink's `pemja` dependency has no ARM Linux wheel, so pip compiles it. The README's old workaround (`platform: linux/amd64`) works too, but runs Flink under x86 emulation, which would distort the numbers this project measures. |
| Kafka + Flink stack | Topics `aq-readings` and `aq-anomalies` (4 partitions each); 1 TaskManager with 4 slots | Needed for everything else. |
| Python environment | `.venv` with `confluent-kafka` and `certifi` | Producer, checker and measurement scripts. `certifi` fixes HTTPS for the python.org Python. |
| Dataset | `data/processed/readings.csv`: 118,898 readings, 9 sensors, Jun–Aug 2023 (about 291k API points used) | Same 9 sensors as the team's dataset, so results are comparable. |
| Tests | All 14 pass, including the Kafka end-to-end test (complete and in order) | Shows the input side drops and reorders nothing, so any loss seen later comes from the Flink side. |
| Producer baseline (step 2) | See below | Rules out the producer as a bottleneck. |
| Pass-through job (step 1, interim) | `flink/jobs/passthrough.py`: copies `aq-readings` to `aq-anomalies` unchanged, keyed by `sensor_id`, from the latest offset | Something to test the measurement scripts on while Maria is away, and a baseline: the cost of Kafka + Flink with no computation. |
| Latency consumer (step 3) | `analysis/measure_latency.py`: one CSV row per message, latency = Mac receive time − `produce_ts_ms`; prints `READY` (flushed) once partitions are assigned; counts malformed messages as errors | Tested at 8,000 msg/s: every message received, malformed test messages counted, not crashed on. |

---

## Findings so far

### Producer baseline re-run (2026-12-08, clean stack, no Flink job)

low 500.1, medium 2,000.1, high 8,000.1 msg/s (15 s each); max (`--rate 0`) 231,304 /
243,122 / 229,308 msg/s. All PASS. Raw files: `analysis/results/baseline_2026-12-08/`.
The max runs now agree within 6%; the 2x spread on 2026-12-07 was most likely the second
(stale) VM competing for CPU, not machine noise. Steady fixed rates hold up to 250k msg/s
after a 2–4 s start-up wobble (measured on the stale VM; re-check in the throughput grid).

Also fixed 2026-12-08: `measure_throughput.py` sampled every ~3.5 s instead of 1 s when
topics were idle (assigned partitions start fetches that offset queries wait behind);
the partitions are now paused.

### Producer baseline (2026-12-07)

Apple M2 Max, Colima VM with 6 CPUs and 8 GB, producer running on the Mac, `--spread-sensors 4`.
The Flink job was cancelled during these runs so it didn't compete for CPU.
Raw files: `analysis/results/baseline/`.

| Run | Target (msg/s) | Actual (msg/s) | Messages | Drop/order check |
|---|---|---|---|---|
| low | 500 | 500.1 | 7,500 | PASS |
| medium | 2,000 | 2,000.1 | 30,000 | PASS |
| high | 8,000 | 8,000.0 | 120,000 | PASS |
| max (`--rate 0`), 3 runs | none | 235,759 / 108,303 / 224,494 | 300,000 each | PASS |

- **The producer is not a bottleneck.** Even the slowest max run is 13× the high preset.
- **The machine is noisy.** The three max runs differ by more than 2×. Repeat every experiment
  and report the median and spread.
- **Partitions are uneven.** 9 sensors over 4 partitions is 3+2+2+2, so partition 0 carries about
  33% of messages and the others about 22% each. At parallelism 4, the worker reading
  partition 0 sets the pace. Mention this when explaining the scaling results.
- **`--rate 0` is bursty:** the producer sends in bursts with idle seconds between them. Use
  fixed `--rate` steps for throughput sweeps, not `--rate 0`.

### Pass-through latency (parallelism 2, 8,000 msg/s)

Measured with `measure_latency.py` (exploratory runs, not yet the formal grid):

| Seconds into run | p50 | p95 | p99 |
|---|---|---|---|
| 0–5 (warm-up) | 1,656 ms | 3,842 ms | 4,034 ms |
| 5–30 (steady) | ~4.5 ms | ~7 ms | ~8–9 ms |

- **Steady-state baseline: about 4.5 ms (p50) and 8 ms (p99)** for Kafka → Flink → Kafka with
  no computation. Repeated in three separate runs (p99 7.7–9.0 ms).
- **The first ~5 seconds are about 400× slower** (JVM warm-up, connections). Drop the warm-up
  in the analysis step, or the medians are badly inflated. Keep the raw rows so the cutoff can
  be changed later.
- Latency stays flat at 8,000 msg/s, so nothing is falling behind at that rate.

### Pass-through at the producer's maximum rate (1M messages, `--rate 0`)

| Second | Produced | Received | p50 latency |
|---|---|---|---|
| 0 | 100,001 | 141,822 | 3,182 ms |
| 3 | 257,349 | 103,247 | 1,275 ms |
| 4 | 286,222 | 97,799 | 3,514 ms |
| 5 | 276,787 | 87,980 | 4,468 ms |
| 7–8 | 0 | ~115,000/s | (draining the backlog) |

- **Saturation happens somewhere around 90,000–140,000 msg/s**: output below input, backlog
  growing, latency rising to seconds, messages still arriving after the producer stopped.
- **That limit was the Python latency consumer's, not Flink's** (settled 2026-12-08, below).

### Pass-through throughput, measured from Kafka offsets (2026-12-08)

`measure_throughput.py` during a 1M-message `--rate 0` burst, parallelism 2, one run:

| Second | Input (msg/s) | Output (msg/s) | Backlog |
|---|---|---|---|
| 1 | 35,919 | 67,529 | 25,146 |
| 2 | 315,846 | 368,093 | −1,133 |
| 3 | 289,156 | 289,203 | −2,184 |
| 4 | 282,088 | 281,989 | −1,052 |
| 5 | 33,079 | 31,693 | 0 |

- **Flink kept pace with the producer's maximum (~290k msg/s)**: both totals grew by exactly
  1,000,000 and finished in the same one-second sample, with no backlog to drain. So the
  pass-through job's limit is above what one producer process sends.
- **Backlog wobbles by about ±2k during bursts.** The output topic is queried a few ms after
  the input one; at 290k msg/s that is ~1.5k messages. Treat |backlog| < ~2k as flat.
- **`busyTimeMsPerSecond` lags**: it read 0 during the burst and 9 after it. Read it at the end
  of runs of 60 s or more, as planned.
- One run only; repeat once in the step 5 grid before relying on it.

### Flink REST metrics: what works and what doesn't (tested live)

| Metric | What it showed | Use it? |
|---|---|---|
| `numRecordsInPerSecond` (task level) | Always 0 | No: a source task has no upstream input. |
| `Source__readings[1].numRecordsOutPerSecond` | Stuck at ~36,667/s whatever the producer did | No, not for short runs: 60-second moving average, refreshed every ~10 s. |
| `Source__readings[1].numRecordsOut` (total) | Changes in steps every 10–15 s | Rough cross-check only, comparing values far apart. |
| `pendingRecords` | 0, even while latency was 5 s | No: misleading here. |
| `backPressuredTimeMsPerSecond` | Always 0 | Not for the pass-through job: Flink fuses it into one task, and backpressure is only measured between tasks. It **will** matter for Maria's job (a keyed job is split into several tasks). |
| `busyTimeMsPerSecond` (agg=max) | 50–60 ms/s | Yes, as supporting evidence: near 1000 means a worker is saturated. Sample at the end of a run of 60 s or more. |
| Consumer-group lag (`kafka-consumer-groups.sh`) | — | No: Flink reports its position to Kafka only on checkpoints, and checkpointing is off. |

---

## What needs to be done

### 1. Agree on the output message with Maria (blocking for step 5c only)

**What:** decide what Flink's job writes to `aq-anomalies`, and how often.

**Why:** end-to-end latency is measured on Flink's output, so the output has to carry
`produce_ts_ms` (and `sensor_id`, `seq`, `run_id`, which `measure_latency.py` requires).
Two things need deciding:
- **Which input record's timestamp?** A rolling average combines several readings. Agree to
  carry the **newest** input's `produce_ts_ms`. That measures "how long after the last reading
  arrived did the result appear", which is the usual definition.
- **How many samples?** If only threshold anomalies are written, there are only a handful of
  outputs per run, too few for stable p95/p99. Ask for a measurement mode that writes every
  aggregate (or every Nth), with an `is_anomaly` field.

Also agree whether the rolling window is per record (keyed state, emits on each reading) or
time-based (emits when the window closes). A time-based window adds waiting time that comes
from the window, not from Kafka or Flink being slow. Report it separately.

Also ask whether her job enables checkpointing. If it does and the pass-through doesn't, the
comparison isn't like for like.

### 4. Throughput measurement: `analysis/measure_throughput.py` — DONE

**Method: Kafka topic end offsets, sampled once a second.** Summed over partitions:
- `aq-readings` total = messages produced so far (input)
- `aq-anomalies` total = messages Flink has written so far (output)
- input rate and output rate = change per second
- backlog = input total − output total (pass-through only: one output per input)

With confluent-kafka: `consumer.get_watermark_offsets(TopicPartition(topic, p))[1]` is a
partition's end offset.

**Why this method:** it's exact, has no averaging window, doesn't depend on the Python latency
consumer keeping up, and involves no clocks. The Flink REST rates proved unusable for this
(see "Findings").

**The script should:**
1. take the topics, sampling interval, duration and output file as options
2. every second, write `time, in_total, out_total, in_rate, out_rate, backlog` to a CSV
3. optionally record `busyTimeMsPerSecond` (agg=max) from
   `GET /jobs/<job_id>/vertices/<vertex_id>/subtasks/metrics?get=busyTimeMsPerSecond&agg=max`
4. stop on Ctrl+C or after the duration

**Open questions to decide while writing it:**
- The first sample has no previous value to compute a rate from: what is written for it?
- Maria's job won't write one output per input, so `in_total − out_total` stops meaning
  backlog. Candidate replacement for the input side: the Flink source's `numRecordsOut` (what
  Flink has read), compared with `aq-readings`' end offset.

**Sweep rates (updated 2026-12-08):** the pass-through job kept up with ~290k msg/s, so the
old steps (16k–128k) would never find its limit. First find the producer's highest steady
`--rate` (try 100k, 150k, 200k for 60 s each, and check `--rate-log` holds the target). If
Flink at parallelism 1 still keeps up with that, the pass-through's limit can't be reached
with one producer: either run 2–3 producer processes in parallel, or report "at least X" and
spend the sweep on Maria's job, whose windows will cost far more per message.

**Definition of sustainable throughput:** run fixed rates in steps for 60 s each. A rate is sustainable if, after warm-up, the backlog stays
flat (it may wobble but doesn't grow). The maximum sustainable throughput is the highest rate
that passes. Repeat at parallelism 1, 2 and 4.

**First test once written:** re-run the 1M-message max-rate burst with both scripts. If
`aq-anomalies`' end offset keeps pace with input while the latency consumer falls behind, the
~100k msg/s limit was the consumer's, not Flink's.

### 5. Experiment runner (`analysis/run_grid.py` or a shell script; `run_experiments.sh` is Tisya's)

**What:** run every combination automatically:
- **Rate:** 500, 2,000, 8,000 (latency grid), plus the sweep rates from step 4 (throughput)
- **Flink parallelism:** 1, 2, 4. Always pass `-p` to `flink run`; the default in
  `docker-compose.yml` is 2, and every run's setting should be on record.
- **Kafka partitions:** 4 to start; 8 as a follow-up. That needs
  `INPUT_PARTITIONS=8 docker compose up -d` after `down -v`, `--spread-sensors 8`, and more
  TaskManager slots.

For each combination:
1. cancel any running job (`PATCH /jobs/<id>?mode=cancel`) and wait until it's cancelled
2. submit the job with `-p P` and wait until it's RUNNING
3. start `measure_latency.py` and `measure_throughput.py`, and wait for `READY`
4. run the producer for a fixed time with `--spread-sensors`, `--rate-log` and `--stats-out`
5. wait for the consumers to finish, then run `verify_topic.py`
6. save everything under `analysis/results/raw/<experiment>/<run>/`, with a small JSON of the
   settings (rate, parallelism, partitions, repeat number, job name)

**Why these choices:**
- **About 60-second runs, with at least the first 5–10 s discarded in analysis:** see the
  warm-up finding above.
- **3 repeats per combination** (5 if repeats disagree a lot): the machine is noisy.
- **Automated, not by hand:** reproducible by teammates and safe to run unattended.
- **`--spread-sensors` always equal to the partition count:** with only 9 sensors, Kafka's
  hashing leaves partitions empty.

Housekeeping: done by the `main` merge (`analysis/results/` is ignored). Commit chosen
summaries and charts with `git add -f`.

### 6. Analysis and charts

**What:** a script or notebook that reads `analysis/results/` and produces:
- latency p50, p95 and p99 against input rate, one line per parallelism setting (warm-up dropped)
- maximum sustainable throughput against parallelism (does 4 give twice the throughput of 2?)
- a latency distribution (CDF) for a few representative runs
- one summary table with every combination, including the spread across repeats

**Why:** averages hide tail latency, and tail latency is what an alerting system cares about.
The throughput-against-parallelism chart answers the project's main question, whether adding
Flink workers scales. Expect sub-linear scaling: all workers share one 6-CPU VM with Kafka,
the producer runs on the same Mac, and partition 0 carries a third of the data.

### 7. Write-up: threats to validity

Record the setup so results can be interpreted:
- Mac model (M2 Max), CPU count and memory; Colima VM size (6 CPUs, 8 GB); Docker 29.5,
  Kafka 3.7.0 and Flink 1.18.1
- the producer and both measurement consumers run on the same machine, sharing CPU with the VM
- a single Kafka broker with replication factor 1, so no replication cost (unlike production)
- uneven partitions (3+2+2+2 sensors)
- the event-time replay: 3 months of 10-minute data replayed in minutes, so event time moves
  far faster than wall-clock time. That matters for any event-time window or watermark settings.
- the pass-through job runs without checkpointing

---

## Order of work

1. ~~Producer baseline, pass-through job, latency consumer~~ (done 2026-12-07)
2. ~~Step 4: `measure_throughput.py`, and the max-rate test~~ (done 2026-12-08: the limit
   was the latency consumer's)
3. **Next:** find the producer's highest steady rate, then step 5: the runner. Start the pass-through grid running, and write the chart code (step 6)
   while it runs
4. When Maria's job writes to `aq-anomalies` in the agreed format: run the same grid on it
5. Steps 6 and 7

## Day-to-day commands

```bash
export PATH="$HOME/.local/lima/bin:$HOME/.local/bin:$PATH"   # if not in ~/.bash_profile yet
colima start                       # after a reboot
docker compose up -d               # start Kafka + Flink
source .venv/bin/activate
python -m unittest discover tests  # all 14 should pass
docker compose down                # stop (add -v to wipe Kafka data)
colima stop                        # stop the VM
```

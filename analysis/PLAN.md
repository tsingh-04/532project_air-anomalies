# Performance evaluation plan (Shivansh)

Status as of 2026-12-07: what is done, what is left, and why each step is done this way.

**About AI use:** the main README says AI was used for setup, Docker, tests, comments and
documentation, not to write the project's main code. The measurement and analysis code below
(steps 3–7) is Shivansh's to write. AI help on these steps is limited to the README's categories:
reviewing, writing tests, adding comments, and Docker/setup work. If that changes, update the
"AI use" section of the main README to match.

---

## Done

| What | Result | Why it was needed |
|---|---|---|
| Docker without admin rights | Colima VM with 6 CPUs and 8 GB, set up by `setup_mac_no_sudo.sh` | The lab Mac has no sudo, so Docker Desktop can't be installed. Colima runs Docker in a user-space VM using macOS's built-in virtualization. |
| Flink image builds on Apple Silicon | `flink/Dockerfile` installs a compiler and the JDK headers for the PyFlink install step | PyFlink's `pemja` dependency has no ARM Linux wheel, so pip compiles it. The README's old workaround (`platform: linux/amd64`) works too, but runs Flink under x86 emulation, which would distort the numbers this project measures. |
| Kafka + Flink stack | Topics `aq-readings` and `aq-anomalies` (4 partitions each); 1 TaskManager with 4 slots | Needed for everything else. |
| End-to-end check | A test message went Mac producer → Kafka → Flink and arrived intact, with `produce_ts_ms` | Confirms the path that latency will be measured on. |
| Python environment | `.venv` with `confluent-kafka` and `certifi` | Producer, checker and future measurement scripts. `certifi` fixes HTTPS for the python.org Python. |
| Dataset | `data/processed/readings.csv`: 118,898 readings, 9 sensors, Jun–Aug 2023 (about 291k API points used) | Same 9 sensors as the team's dataset, so results are comparable. |
| Tests | All 14 pass, including the Kafka end-to-end test (complete and in order) | Shows the input side drops and reorders nothing, so any loss seen later comes from the Flink side. |

### Producer baseline on this machine (step 2, done 2026-12-07)

Apple M2 Max, Colima VM with 6 CPUs and 8 GB, producer running on the Mac, `--spread-sensors 4`.
The Flink job was cancelled during these runs so it didn't compete for CPU.
Raw files: `analysis/results/baseline/`.

| Run | Target (msg/s) | Actual (msg/s) | Messages | Drop/order check |
|---|---|---|---|---|
| low | 500 | 500.1 | 7,500 | PASS |
| medium | 2,000 | 2,000.1 | 30,000 | PASS |
| high | 8,000 | 8,000.0 | 120,000 | PASS |
| max (`--rate 0`), 3 runs | none | 235,759 / 108,303 / 224,494 | 300,000 each | PASS |

What this shows:
- **The producer is not a bottleneck.** Even the slowest max run is 13× the high preset, so any
  limit found later is in Kafka or Flink.
- **The machine is noisy.** The three max runs differ by more than 2×. Repeat every experiment
  and report the median and spread.
- **Partitions are uneven.** 9 sensors over 4 partitions is 3+2+2+2, so partition 0 carries about
  33% of messages and the others about 22% each. At parallelism 4, the worker reading
  partition 0 sets the pace. Mention this when explaining the scaling results.

---

## What needs to be done

### 1. Agree on the output message with Maria (blocking)

**What:** decide what Flink's job writes to `aq-anomalies`, and how often.

**Why:** end-to-end latency is measured on Flink's output, so the output has to carry
`produce_ts_ms` (and ideally `sensor_id`, `seq`, `run_id`). Two things need deciding:
- **Which input record's timestamp?** A rolling average combines several readings. Agree to
  carry the **newest** input's `produce_ts_ms`. That measures "how long after the last reading
  arrived did the result appear", which is the usual definition.
- **How many samples?** If only threshold anomalies are written, there are only a handful of
  outputs per run, too few for stable p95/p99. Ask for a measurement mode that writes every
  aggregate (or every Nth), with an `is_anomaly` field. Anomaly detection stays the same; the
  benchmark just gets enough data points.

Also agree whether the rolling window is per record (keyed state, emits on each reading) or
time-based (emits when the window closes). A time-based window adds waiting time that comes
from the window, not from Kafka or Flink being slow. That has to be reported separately, or
the latency numbers mean little.

**Until then:** test the measurement scripts against a pass-through job that copies
`aq-readings` to `aq-anomalies`. This also gives a **baseline**: the cost of Kafka + Flink
alone, with no computation. Comparing it with Maria's job shows how much the computation adds.

### 2. Re-run the producer baseline on this machine

**What:** run the low, medium and high presets with `verify_topic.py`, and check the producer
can exceed 8,000 msg/s here (`--rate 0`).

**Why:** the README table was measured on a Linux machine, and says to re-run it on the machine
used for the final experiments. If the producer can't reach a target rate on this Mac, any
"Flink can't keep up" result at that rate would really be a producer limit.

### 3. Latency consumer (`analysis/measure_latency.py`)

**What:** a Kafka consumer on the Mac that reads `aq-anomalies`. For each message it records
`receive_time_ms − produce_ts_ms` and writes one CSV row per message (`run_id`, `sensor_id`,
`seq`, latency).

**Why these choices:**
- **Measure on the Mac, not inside Flink.** The producer stamps `produce_ts_ms` with the Mac's
  clock, while Flink runs inside the Colima VM, whose clock can drift a few milliseconds from
  the Mac's. Reading both timestamps from the same clock removes that error. The latency then
  includes the hop out through Kafka, which is fair, because a real consumer would see it too.
- **Filter by `run_id`** so leftover messages from earlier runs don't mix in.
- **Save raw rows, not just averages**, so percentiles and plots can be recomputed later
  without re-running experiments.

### 4. Throughput measurement

**What:** for each run, record:
- the producer's actual rate (`--rate-log`, already built)
- Flink's processing rate and backpressure, from its REST API on port 8081
  (`numRecordsInPerSecond`, `backPressuredTimeMsPerSecond`)
- consumer lag: whether the Flink consumer group is falling behind on `aq-readings`

**Why:** "throughput" here means the highest input rate Flink can sustain, not just the rate it
was given. The signal that a rate is too high is steadily growing lag, or high backpressure,
with latency climbing throughout the run. At 500, 2,000 and 8,000 msg/s Flink may keep up at
every setting, so also run at increasing rates (for example, doubling them, or `--rate 0`)
until lag grows, to find the saturation point for each parallelism.

### 5. Experiment runner (`analysis/run_experiments.py` or a shell script)

**What:** run every combination automatically:
- **Rate:** 500, 2,000, 8,000, plus the higher rates from step 4
- **Flink parallelism:** 1, 2, 4 (submitted with `flink run -p P`)
- **Kafka partitions:** 4 to start; 8 as a follow-up. That needs
  `INPUT_PARTITIONS=8 docker compose up -d` after `down -v`, `--spread-sensors 8`, and more
  TaskManager slots.

For each combination: cancel the old job, submit the new one, wait until it is running, start
the latency consumer, run the producer for a fixed time with `--spread-sensors`,
`--rate-log` and `--stats-out`, run `verify_topic.py`, and save everything under
`analysis/results/<run_id>/`.

**Why these choices:**
- **About 60-second runs, with the first 10–15 s discarded:** the JVM's just-in-time compiler
  and Kafka connections make the first seconds slow. Including them inflates the averages.
- **3 repeats per combination:** a shared VM is noisy. Repeats show whether a difference
  between two settings is real or noise. Report the median and the spread.
- **Automated, not by hand:** about 3 rates × 3 parallelism settings × 3 repeats is already 27
  runs. A script also makes the results repeatable by teammates.
- **`--spread-sensors` always equal to the partition count:** with only 9 sensors, Kafka's
  hashing leaves partitions empty, and parallelism above the number of busy partitions does
  nothing (see the main README).

### 6. Analysis and charts

**What:** a script or notebook that reads `analysis/results/` and produces:
- latency p50, p95 and p99 against input rate, one line per parallelism setting
- maximum sustainable throughput against parallelism (does 4 give twice the throughput of 2?)
- a latency distribution (CDF) for a few representative runs
- one summary table with every combination

**Why:** averages hide tail latency, and tail latency is what an alerting system cares about.
The throughput-against-parallelism chart answers the project's main question, whether adding
Flink workers scales. Expect sub-linear scaling, because all workers share one 6-CPU VM with
Kafka and the producer.

### 7. Write-up: threats to validity

Record the setup so results can be interpreted:
- Mac model, CPU count and memory; Colima VM size (6 CPUs, 8 GB); Docker, Kafka and Flink versions
- the producer runs on the same machine, sharing CPU with the VM
- a single Kafka broker with replication factor 1, so no replication cost (unlike production)
- the event-time replay: 3 months of 10-minute data replayed in minutes, so event time moves
  far faster than wall-clock time. That matters for any event-time window or watermark settings.

---

## Order of work

1. Step 2 (baseline) and the pass-through job from step 1. These need nobody else.
2. Steps 3 and 4: measure against the pass-through job.
3. Step 5: automate it. Run the full grid on the pass-through job as the baseline.
4. Once Maria's job writes to `aq-anomalies` in the agreed format: run the full grid on it.
5. Steps 6 and 7.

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

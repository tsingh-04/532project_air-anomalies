# Analysis 

Throughput/latency measurement scripts, experiment results, and charts go here.

The producer can write a run summary for each experiment:

```
python producer/replay_producer.py --file data/processed/readings.csv --preset medium --limit 60000 --loop \
    --rate-log results/raw/rate_medium.csv --stats-out results/raw/rate_medium.json
```

`--rate-log` saves how many messages went out each second (`second, messages_sent, target_rate`),
for comparing the actual rate to the target.

Every message includes `produce_ts_ms`, so end-to-end latency = (time Flink emits the result) − `produce_ts_ms`.

## Producer rate experiment

`run_experiments.sh` runs the producer at the three rate presets (30 s each) on the real data,
checks each run for drops and ordering, and writes `analysis/results/send_rate.png` and
`analysis/results/results_table.md` (git-ignored). Needs Docker running and
`data/processed/readings.csv`:

```
bash analysis/run_experiments.sh
```

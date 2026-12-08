#!/usr/bin/env bash
# Runs the producer at the three rate presets on YOUR machine, checks each run,
# and makes the chart + results table for the presentation.
#
#   bash analysis/run_experiments.sh            # about 2 minutes
#
# Output goes to analysis/results/ (git-ignored): send_rate.png and results_table.md.
# Needs: Docker Desktop running, and data/processed/readings.csv already made.
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
PROJECT="$HERE/.."
OUT="$HERE/results"
SECONDS_PER_RUN=30
mkdir -p "$OUT"
cd "$PROJECT"

[ -f data/processed/readings.csv ] || { echo "data/processed/readings.csv not found. Run the data prep first."; exit 1; }
docker info > /dev/null 2>&1 || { echo "Docker isn't running. Open Docker Desktop and try again."; exit 1; }

echo "==> Installing Python packages (confluent-kafka, matplotlib) if needed..."
python3 -c "import confluent_kafka, matplotlib" 2>/dev/null || pip3 install -q confluent-kafka matplotlib

echo "==> Starting Kafka..."
docker compose up -d kafka kafka-init
for i in $(seq 1 30); do
  [ "$(docker inspect -f '{{.State.Status}}' kafka-init 2>/dev/null)" = "exited" ] && break
  sleep 2
done

for preset in low medium high; do
  case $preset in low) rate=500;; medium) rate=2000;; high) rate=8000;; esac
  echo "==> $preset preset: $rate msg/s for $SECONDS_PER_RUN seconds"
  python3 producer/replay_producer.py --file data/processed/readings.csv --preset $preset \
      --limit $((rate * SECONDS_PER_RUN)) --loop --spread-sensors 4 \
      --rate-log "$OUT/$preset.csv" --stats-out "$OUT/$preset.json" | tail -1
  python3 producer/verify_topic.py --stats "$OUT/$preset.json" | tee "$OUT/${preset}_check.txt"
done

echo "==> Making the chart and results table..."
python3 "$HERE/make_results.py" "$OUT"
echo
echo "Done. Open $OUT/send_rate.png and $OUT/results_table.md"

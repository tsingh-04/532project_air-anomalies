#!/usr/bin/env python3
"""
Clean the raw sensor files into one time-ordered file for the producer.

Reads   data/raw/sensor_<index>_<start>.csv   (time_stamp, pm2.5_atm_a, pm2.5_atm_b)
        (all date ranges for a sensor are combined)
        data/raw/sensors.csv          (sensor locations)
Writes  data/processed/readings.csv   (sensor_id, event_time, pm25, latitude, longitude)

Cleaning rules:
  - a channel value is invalid if it is missing, negative or above 1000 ug/m3
  - both channels must be valid; pm25 = average of A and B
  - drop the row if A and B disagree: |A-B| > 5 AND |A-B| / average > 70%
    (the A/B check used by EPA's AirNow Fire and Smoke Map; Barkjohn et al. 2021
    used a similar 5 ug/m3 and 60% check on 24-hour averages)
  - round timestamps down to the 10-minute grid and drop duplicates
  - drop sensors with less than half as many rows as the best sensor

    python data_prep/clean_data.py
"""
import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MAX_PM25 = 1000.0
PERIOD_S = 600          # 10-minute averages


def to_float(value):
    """Return a valid PM2.5 value, or None if it is missing or out of range."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if 0 <= v <= MAX_PM25 else None


def combine_ab(a, b):
    """Average channels A and B, or return None if either is bad or they disagree."""
    if a is None or b is None:
        return None
    diff, avg = abs(a - b), (a + b) / 2
    if diff > 5 and diff / avg > 0.7:
        return None
    return avg


def load_sensor_file(path):
    """Return ({unix_time: pm25}, rows_dropped) for one raw sensor file."""
    readings, dropped = {}, 0
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            try:
                ts = int(float(row["time_stamp"]))
            except (KeyError, ValueError):
                dropped += 1
                continue
            ts -= ts % PERIOD_S                     # align to the 10-minute grid
            pm25 = combine_ab(to_float(row.get("pm2.5_atm_a")), to_float(row.get("pm2.5_atm_b")))
            if pm25 is None or ts in readings:
                dropped += 1
                continue
            readings[ts] = round(pm25, 2)
    return readings, dropped


def load_locations(path):
    """Return {sensor_index: (lat, lon)} from sensors.csv, or {} if it doesn't exist."""
    if not Path(path).exists():
        return {}
    with open(path, newline="") as f:
        return {r["sensor_index"]: (r["latitude"], r["longitude"]) for r in csv.DictReader(f)}


def clean(raw_dir, out_path, min_coverage=0.5):
    raw_dir = Path(raw_dir)
    files = sorted(raw_dir.glob("sensor_*.csv"))
    if not files:
        raise SystemExit(f"No sensor_*.csv files in {raw_dir}. Run data_prep/fetch_purpleair.py first.")
    locations = load_locations(raw_dir / "sensors.csv")

    sensors, dropped = {}, {}
    for path in files:
        index = path.stem.split("_")[1]          # sensor_<index>_<start>.csv
        readings, n_dropped = load_sensor_file(path)
        sensors.setdefault(index, {}).update(readings)   # combine date ranges
        dropped[index] = dropped.get(index, 0) + n_dropped
    for index in sorted(sensors, key=int):
        print(f"pa_{index}: kept {len(sensors[index])} rows, dropped {dropped[index]}")

    best = max(len(r) for r in sensors.values()) or 1
    rows = []
    for index, readings in sensors.items():
        if len(readings) < min_coverage * best:
            print(f"pa_{index}: removed, too little data")
            continue
        lat, lon = locations.get(index, ("", ""))
        rows += [(ts, f"pa_{index}", pm25, lat, lon) for ts, pm25 in readings.items()]
    rows.sort()     # by time, then sensor: this is the replay order

    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["sensor_id", "event_time", "pm25", "latitude", "longitude"])
        for ts, sensor, pm25, lat, lon in rows:
            iso = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            w.writerow([sensor, iso, pm25, lat, lon])
    print(f"Wrote {len(rows):,} readings to {out_path}")
    return rows


def main():
    p = argparse.ArgumentParser(description="Clean raw PurpleAir files for the producer.")
    p.add_argument("--raw-dir", default=PROJECT_ROOT / "data" / "raw")
    p.add_argument("--out", default=PROJECT_ROOT / "data" / "processed" / "readings.csv")
    args = p.parse_args()
    clean(args.raw_dir, args.out)


if __name__ == "__main__":
    main()

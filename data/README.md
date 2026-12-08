# Data

| Folder | In git? | Contents |
|---|---|---|
| `raw/` | No | PurpleAir downloads: `sensors.csv` + one file per sensor per period |
| `processed/` | No | Cleaned `readings.csv` fed to the producer |
| `sensors_used.csv` | Yes | The 9 sensors in the final dataset, with coordinates |

The downloaded data is not in the repo (Gradescope caps uploads at 100 MB). The steps below recreate it.

## Dataset

- **Source:** PurpleAir outdoor sensors, via the PurpleAir API 
- **Area:** Boston metro (lat 42.20–42.50, lon −71.30 to −70.90)
- **Period:** June 1 – August 31, 2023 (UTC). Includes the Canadian wildfire smoke episode, so there are real PM2.5 spikes
- **Resolution:** 10-minute averages from both of the sensor's channels (`pm2.5_atm_a` and `pm2.5_atm_b`), averaged into one `pm25` value
- **Sensors:** 15 were selected as online for the whole period. 9 remained after cleaning; the other 6 had too little valid data. Only those 9 were downloaded for July–August
- **Size:** 118,898 readings from 9 sensors in `data/processed/readings.csv`

`find_sensors.py` depends on live API data (`last_seen`), so running it today may return a different set of 15. The sensors we actually used are listed in `data/sensors_used.csv`.

## Recreate it

Needs a PurpleAir API read key (free at develop.purpleair.com; new accounts get 1M points).

```bash
cp .env.example .env                              # paste your READ key into .env (git-ignored)
mkdir -p data/raw
cp data/sensors_used.csv data/raw/sensors.csv     # the 9 sensors we used, with coordinates
python data_prep/fetch_purpleair.py --estimate    # check the cost first (should list 9 sensors)
python data_prep/fetch_purpleair.py               # June -> data/raw/sensor_<index>_2023-06-01.csv
python data_prep/fetch_purpleair.py --start 2023-07-01 --end 2023-09-01   # July-Aug
python data_prep/clean_data.py                    # -> data/processed/readings.csv
```

To choose sensors from scratch instead (you may get a different set), run
`python data_prep/find_sensors.py` in place of the `cp` line.

The data-prep scripts use only the Python standard library. Run the tests with
`python -m unittest discover tests`.

## Cleaning rules

- Drop a reading if either channel is missing, negative or above 1000 µg/m³.
- `pm25` is the average of channels A and B. If the channels disagree (differ by more than
  5 µg/m³ **and** more than 70% of their average), the reading is dropped. These are the
  thresholds of the A/B check on EPA's AirNow Fire and Smoke Map. We apply them to 10-minute
  averages and do not apply EPA's humidity screening or correction equation, so `pm25`
  values are uncorrected sensor readings.
- Round timestamps down to the 10-minute grid and drop duplicates.
- Drop sensors with less than half as much data as the best sensor.

## Format the producer expects

```
sensor_id,event_time,pm25,latitude,longitude
pa_3642,2023-06-01T00:00:00Z,9.42,42.380974,-71.10436
```

- `event_time`: ISO-8601, UTC
- `pm25`: PM2.5 in µg/m³
- `latitude`, `longitude`: from `data/raw/sensors.csv`
- Rows are sorted by `event_time`. This is the replay order
- A producer run longer than the file (such as the 240,000-message `high` preset) replays it
  from the start, so `event_time` jumps backward at each loop
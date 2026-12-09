"""
Tests for the replay producer and the topic checker. No Kafka needed.

    python -m unittest discover tests
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "producer"))

from replay_producer import PRESETS, make_messages, parse_args, read_rows, replay  # noqa: E402
from verify_topic import check                                                    # noqa: E402



def rows(n_sensors=3, per_sensor=4):
    return [{"sensor_id": f"pa_{s}", "event_time": f"t{i}", "pm25": 1.0}
            for i in range(per_sensor) for s in range(n_sensors)]


class TestProducer(unittest.TestCase):
    def test_key_is_sensor_id_and_seq_counts_per_sensor(self):
        msgs = list(make_messages(rows(3, 4)))
        self.assertTrue(all(key == m["sensor_id"] for key, m in msgs))
        for s in ("pa_0", "pa_1", "pa_2"):
            self.assertEqual([m["seq"] for k, m in msgs if k == s], [0, 1, 2, 3])

    def test_limit_and_loop(self):
        msgs = list(make_messages(rows(2, 3), limit=10, loop=True))
        self.assertEqual(len(msgs), 10)
        self.assertEqual([m["seq"] for k, m in msgs if k == "pa_0"], [0, 1, 2, 3, 4])

    def test_advance_time_on_loop_keeps_event_time_increasing(self):
        data = [{"sensor_id": "pa_0", "event_time": f"2023-06-01T00:{m:02d}:00Z", "pm25": 1.0}
                for m in (0, 10, 20)]
        times = [m["event_time"] for _, m in make_messages(data, limit=7, loop=True,
                                                          advance_time=True)]
        self.assertEqual(times, ["2023-06-01T00:00:00Z", "2023-06-01T00:10:00Z",
                                 "2023-06-01T00:20:00Z", "2024-06-01T00:00:00Z",
                                 "2024-06-01T00:10:00Z", "2024-06-01T00:20:00Z",
                                 "2025-06-01T00:00:00Z"])
        self.assertEqual(times, sorted(times))
        self.assertEqual(data[0]["event_time"], "2023-06-01T00:00:00Z")   # input rows unchanged

    def test_rate_is_close_to_target(self):
        sent_values = []
        sent, seconds, _ = replay(make_messages(rows(5, 100)), lambda k, v: sent_values.append(v),
                                  rate=1000, run_id=1)
        self.assertEqual(sent, 500)
        self.assertAlmostEqual(sent / seconds, 1000, delta=30)   # within 3%
        msg = json.loads(sent_values[0])
        for field in ("sensor_id", "event_time", "pm25", "seq", "run_id", "produce_ts_ms"):
            self.assertIn(field, msg)

    def test_presets(self):
        self.assertEqual(parse_args(["--file", "x", "--preset", "high"]).rate, PRESETS["high"])
        self.assertEqual(parse_args(["--file", "x"]).rate, 100)

    def test_read_rows(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "readings.csv"
            path.write_text("sensor_id,event_time,pm25,latitude,longitude\n"
                            "pa_3642,2023-06-01T00:00:00Z,9.42,42.38,-71.10\n"
                            "pa_11626,2023-06-01T00:00:00Z,7.5,,\n")
            data = read_rows(path)
        self.assertEqual(len(data), 2)
        self.assertEqual(data[0]["pm25"], 9.42)
        self.assertEqual(data[0]["latitude"], 42.38)
        self.assertIsNone(data[1]["latitude"])


class TestCheck(unittest.TestCase):
    def msgs(self, seqs, partition=0):
        return [(partition, {"sensor_id": "a", "seq": s}) for s in seqs]

    def test_good_run_passes(self):
        self.assertEqual(check(self.msgs([0, 1, 2])), [])

    def test_catches_drop_duplicate_and_reorder(self):
        self.assertTrue(check(self.msgs([0, 2, 3])))
        self.assertTrue(check(self.msgs([0, 1, 1, 2])))
        self.assertTrue(check(self.msgs([0, 2, 1])))

    def test_catches_sensor_in_two_partitions(self):
        self.assertTrue(check(self.msgs([0], 0) + [(1, {"sensor_id": "a", "seq": 1})]))


if __name__ == "__main__":
    unittest.main()

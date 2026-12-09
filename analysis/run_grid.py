"""
Runs the experiment grid: every combination of input rate, Flink parallelism and repeat.

For each run it:
  1. cancels any running Flink job and waits until it is gone
  2. deletes and recreates the Kafka topics, so every run starts from empty topics
     (keeps verify_topic.py fast and the offset counts clean)
  3. submits the job with -p P and waits until all its tasks are RUNNING
  4. starts measure_throughput.py (and measure_latency.py in latency mode), waits for READY
  5. runs the producer for --duration seconds at the target rate
  6. waits for the measurement scripts to finish, then (latency mode) runs verify_topic.py
  7. saves everything under <out>/<experiment>/p<P>_r<rate>_rep<N>/ with a settings.json

Two modes:
  latency     both measurement scripts + verify_topic.py. For rates the Python latency
              consumer keeps up with (it tops out around 100k msg/s).
  throughput  measure_throughput.py only (Kafka offsets). For the high-rate sweep.

Examples:
  python analysis/run_grid.py --experiment passthrough_latency --mode latency \\
      --rates 500 2000 8000 --parallelism 1 2 4 --repeats 3
  python analysis/run_grid.py --experiment passthrough_throughput --mode throughput \\
      --rates 50000 100000 150000 200000 250000 --parallelism 1 2 4 --repeats 3

Needs the Docker stack running (docker compose up -d) and data/processed/readings.csv.
Results go to analysis/results/raw/ (git-ignored).
"""

import argparse, itertools, json, os, re, subprocess, sys, time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable

JOBS = {
    # name -> command run inside the jobmanager container; {p} is the parallelism
    "passthrough": "flink run -d -p {p} -py /opt/flink/jobs/passthrough.py",
    # Maria's job (branch marsof02/flink); its Dockerfile builds the jar into /opt/flink/usrlib
    "maria": "flink run -d -p {p} -c pm25report.ReadingFunctionJob /opt/flink/usrlib/airquality-0.1.jar kafka",
}
TOPICS = ["aq-readings", "aq-anomalies"]


def parse_args():
    p = argparse.ArgumentParser(description="Run the throughput/latency experiment grid")
    p.add_argument("--experiment", required=True, help="Name of this experiment (output folder)")
    p.add_argument("--mode", choices=["latency", "throughput"], required=True)
    p.add_argument("--job", default="passthrough", choices=sorted(JOBS), help="Flink job to run")
    p.add_argument("--rates", type=int, nargs="+", required=True, help="Input rates in msg/s")
    p.add_argument("--parallelism", type=int, nargs="+", default=[1, 2, 4])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--duration", type=int, default=60, help="Seconds the producer runs per run")
    p.add_argument("--partitions", type=int, default=4, help="Kafka partitions (= --spread-sensors)")
    p.add_argument("--drain", type=int, default=15,
                   help="Seconds to keep measuring after the producer stops")
    p.add_argument("--out", default=os.path.join(ROOT, "analysis", "results", "raw"))
    p.add_argument("--flink-rest-url", default="http://localhost:8081")
    p.add_argument("--data", default=os.path.join(ROOT, "data", "processed", "readings.csv"))
    p.add_argument("--skip-existing", action="store_true",
                   help="Skip runs whose folder already has settings.json (to resume a grid)")
    return p.parse_args()


# ---------- Flink REST ----------

def rest(url, method="GET"):
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=10) as r:
        body = r.read()
    return json.loads(body) if body else {}


def running_jobs(base):
    return [j["id"] for j in rest(f"{base}/jobs")["jobs"]
            if j["status"] not in ("CANCELED", "FINISHED", "FAILED")]


def cancel_all_jobs(base, timeout=60):
    for jid in running_jobs(base):
        rest(f"{base}/jobs/{jid}?mode=cancel", method="PATCH")
    deadline = time.time() + timeout
    while running_jobs(base):
        if time.time() > deadline:
            raise RuntimeError("Flink jobs did not cancel in time")
        time.sleep(1)


def wait_job_running(base, jid, timeout=60):
    """Wait until the job and every one of its tasks is RUNNING."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = rest(f"{base}/jobs/{jid}")
        if job["state"] in ("FAILED", "CANCELED", "FINISHED"):
            raise RuntimeError(f"Job {jid} ended with state {job['state']}")
        tasks = job.get("status-counts", {})
        total = sum(tasks.values())
        if job["state"] == "RUNNING" and total and tasks.get("RUNNING", 0) == total:
            return job
        time.sleep(1)
    raise RuntimeError(f"Job {jid} was not RUNNING after {timeout} s")


# ---------- Docker / Kafka ----------

def compose(*cmd, check=True):
    return subprocess.run(["docker", "compose", *cmd], cwd=ROOT, check=check,
                          capture_output=True, text=True)


def reset_topics(partitions, timeout=60):
    kt = "/opt/kafka/bin/kafka-topics.sh"
    bs = "--bootstrap-server kafka:9092"
    for t in TOPICS:
        compose("exec", "-T", "kafka", "bash", "-c", f"{kt} {bs} --delete --topic {t}", check=False)
    # Deletion is asynchronous: retry the create until the old topic is really gone.
    deadline = time.time() + timeout
    for t in TOPICS:
        while True:
            r = compose("exec", "-T", "kafka", "bash", "-c",
                        f"{kt} {bs} --create --topic {t} --partitions {partitions} "
                        f"--replication-factor 1", check=False)
            if r.returncode == 0:
                break
            if time.time() > deadline:
                raise RuntimeError(f"Could not recreate topic {t}: {r.stderr.strip()}")
            time.sleep(1)


def submit_job(job, p):
    r = compose("exec", "-T", "jobmanager", *JOBS[job].format(p=p).split())
    m = re.search(r"JobID ([0-9a-f]{32})", r.stdout + r.stderr)
    if not m:
        raise RuntimeError(f"Could not submit job:\n{r.stdout}\n{r.stderr}")
    return m.group(1)


# ---------- measurement processes ----------

def start_and_wait_ready(cmd, log_path, timeout=60):
    """Start a measurement script and block until it prints a line starting with READY."""
    log = open(log_path, "w")
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    deadline = time.time() + timeout
    for line in proc.stdout:
        log.write(line)
        if line.startswith("READY"):
            break
        if time.time() > deadline:
            proc.kill()
            raise RuntimeError(f"{cmd[1]} did not print READY in {timeout} s")
    else:
        raise RuntimeError(f"{cmd[1]} exited before READY; see {log_path}")
    return proc, log


def finish(proc, log, timeout):
    """Copy the rest of a script's output to its log and wait for it to exit."""
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.terminate()
        out, _ = proc.communicate()
    log.write(out or "")
    log.close()
    return proc.returncode


def run_once(args, p, rate, rep, run_dir):
    os.makedirs(run_dir, exist_ok=True)
    base = args.flink_rest_url.rstrip("/")

    cancel_all_jobs(base)
    reset_topics(args.partitions)
    jid = submit_job(args.job, p)
    wait_job_running(base, jid)
    time.sleep(3)   # let the Kafka source finish assigning its splits

    throughput_proc, throughput_log = start_and_wait_ready(
        [PY, "analysis/measure_throughput.py", "--duration", str(args.duration + args.drain + 5),
         "--job-id", jid, "--flink-rest-url", base,
         "--output-file", os.path.join(run_dir, "throughput.csv")],
        os.path.join(run_dir, "throughput.log"))

    latency = None
    if args.mode == "latency":
        latency = start_and_wait_ready(
            [PY, "analysis/measure_latency.py", "--timeout", str(args.drain),
             "--output", os.path.join(run_dir, "latency.csv")],
            os.path.join(run_dir, "latency.log"))

    started = time.time()
    producer = subprocess.run(
        [PY, "producer/replay_producer.py", "--file", args.data, "--rate", str(rate),
         "--limit", str(rate * args.duration), "--loop", "--advance-time-on-loop",
         "--spread-sensors", str(args.partitions),
         "--rate-log", os.path.join(run_dir, "producer_rate.csv"),
         "--stats-out", os.path.join(run_dir, "producer.json")],
        cwd=ROOT, capture_output=True, text=True)
    with open(os.path.join(run_dir, "producer.log"), "w") as f:
        f.write(producer.stdout + producer.stderr)

    if latency:
        finish(*latency, timeout=args.drain + 120)
    finish(throughput_proc, throughput_log, timeout=args.duration + args.drain + 60)

    verify = None
    if args.mode == "latency":
        v = subprocess.run([PY, "producer/verify_topic.py", "--stats",
                            os.path.join(run_dir, "producer.json")],
                           cwd=ROOT, capture_output=True, text=True)
        with open(os.path.join(run_dir, "verify.txt"), "w") as f:
            f.write(v.stdout + v.stderr)
        verify = "PASS" if "PASS" in v.stdout else "FAIL"

    settings = {
        "experiment": args.experiment, "mode": args.mode, "job": args.job, "job_id": jid,
        "rate": rate, "parallelism": p, "partitions": args.partitions, "repeat": rep,
        "duration_s": args.duration, "started_at": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(started)),
        "producer_exit": producer.returncode, "verify": verify,
    }
    with open(os.path.join(run_dir, "settings.json"), "w") as f:
        json.dump(settings, f, indent=2)
    return settings


def main():
    args = parse_args()
    exp_dir = os.path.join(args.out, args.experiment)
    # Repeats on the outside, so a slow patch of time on the machine hits one repeat of
    # every combination instead of all repeats of one combination.
    runs = [(rep, p, rate) for rep in range(1, args.repeats + 1)
            for p, rate in itertools.product(args.parallelism, args.rates)]
    print(f"{len(runs)} runs, about {len(runs) * (args.duration + args.drain + 30) / 60:.0f} min")

    for i, (rep, p, rate) in enumerate(runs, 1):
        run_dir = os.path.join(exp_dir, f"p{p}_r{rate}_rep{rep}")
        if args.skip_existing and os.path.exists(os.path.join(run_dir, "settings.json")):
            print(f"[{i}/{len(runs)}] {run_dir}: exists, skipped")
            continue
        print(f"[{i}/{len(runs)}] p={p} rate={rate} repeat={rep} ...", flush=True)
        try:
            s = run_once(args, p, rate, rep, run_dir)
            print(f"    done (verify: {s['verify']})", flush=True)
        except Exception as e:   # record the failure and carry on with the grid
            os.makedirs(run_dir, exist_ok=True)
            with open(os.path.join(run_dir, "error.txt"), "w") as f:
                f.write(repr(e))
            print(f"    FAILED: {e}", flush=True)

    cancel_all_jobs(args.flink_rest_url.rstrip("/"))
    print(f"Finished. Results in {exp_dir}")


if __name__ == "__main__":
    main()

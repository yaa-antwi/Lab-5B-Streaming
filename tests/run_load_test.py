"""Run one isolated Lab 5B trial. Never drops a database or resets a checkpoint."""
import argparse
import json
import math
import os
import shutil
import subprocess as sp
import sys
import time
from pathlib import Path
from uuid import uuid4
from summarise_load_tests import BASE, ROOT, evaluate, read, summarise


def execute(*cmd, **kwargs):
    return sp.run(cmd, check=True, **kwargs)


def output(*cmd):
    return sp.check_output(cmd,text=True).strip()


def requested_rate(scenario, baseline, multiple):
    if scenario in ("normal","flash"):
        return None
    if not baseline or Path(baseline).name!=baseline or not baseline.startswith("kk5b_"):
        raise SystemExit("Specify --baseline with the normal trial ID")
    ref = evaluate(BASE/baseline)
    if ref["scenario"]!="normal" or ref["target_met"]!="PASS" or ref["minutes"]<10:
        raise SystemExit("Use a reconciled passing normal trial of at least ten minutes")
    return ref["achieved_eps"] * {"triple":3,"peak":6,"stress":multiple}[scenario]


def wait_for(test, limit, description):
    start = time.monotonic()
    while not test():
        if time.monotonic()-start > limit:
            raise RuntimeError("Timed out waiting for "+description)
        time.sleep(1)


def generate(meta, folder, landing):
    cmd = [sys.executable,"event_generator.py","--cohort","cohort_1","--minutes",str(meta["minutes"]),
           "--out",str(landing),"--emit-truth",str(folder/"truth.json")]
    if meta["scenario"] in ("flash","peak"):
        cmd.append("--flash-sale")
    if meta["target_eps"]:
        cmd.extend(["--rate",str(meta["target_eps"])])
    with (folder/"generator.log").open("w") as log:
        start = time.monotonic()
        execute(*cmd,stdout=log,stderr=sp.STDOUT)
        meta.update(seconds=time.monotonic()-start,generated=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario",choices=["normal","flash","triple","peak","stress"])
    parser.add_argument("--baseline")
    parser.add_argument("--multiple",type=float,default=10)
    parser.add_argument("--minutes",type=float)
    a = parser.parse_args()
    duration = a.minutes if a.minutes is not None else (5 if a.scenario=="stress" else 10)
    if not all(math.isfinite(x) and x>0 for x in (duration,a.multiple)):
        parser.error("Duration and multiplier must be positive finite numbers")
    os.chdir(ROOT)
    target = requested_rate(a.scenario,a.baseline,a.multiple)
    trial = "kk5b_"+a.scenario+"_"+uuid4().hex[:10]
    os.environ["TRIAL"] = trial
    compose = ["docker","compose","-f","docker-compose.yml","-f","compose.job04.yml"]
    execute(*compose,"config","--quiet")
    for path in ["jobs/03_stream_shopper_events.py","jobs/04_monitor_freshness.py","tests/check_stream.py",
                 "tests/reference_counts.py","sql/01_streaming_schema.sql","sql/02_stage_batch.sql","event_generator.py"]:
        if not Path(path).is_file():
            raise FileNotFoundError(path)
    folder = BASE/trial
    folder.mkdir(parents=True)
    landing = ROOT/"trials"/trial/"landing"
    landing.mkdir(parents=True)
    (landing.parent/"checkpoints").mkdir()
    Path("logs").mkdir(exist_ok=True)
    meta = dict(trial=trial,scenario=a.scenario,baseline=a.baseline,minutes=duration,target_eps=target)
    def save():
        (folder/"trial.json").write_text(json.dumps(meta,indent=2))
    save()
    print("Trial",trial,flush=True)
    execute(*compose,"up","-d","--wait","db")
    db = compose+["exec","-T","-e","TRIAL="+trial,"db","sh","-c"]
    execute(*db,'createdb -U "$POSTGRES_USER" "$TRIAL"')
    with open("sql/01_streaming_schema.sql","rb") as schema:
        execute(*db,'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$TRIAL"',stdin=schema)
    # Separate one-off Spark container. No published ports, no changes to the normal Spark service.
    execute(*compose,"run","--no-deps","-d","--name",trial,"spark","sleep","infinity")
    inside = ["docker","exec",trial]
    work = "/opt/kloudkart"
    dest = work+"/evidence/load_tests/"+trial
    def launch(command,name):
        execute("docker","exec","-d",trial,"sh","-c",
            f"echo $$ > /tmp/{name}.pid; exec {command} > {dest}/{name}.log 2>&1")
    def log(name):
        p = folder/(name+".log")
        return p.read_text(errors="replace") if p.exists() else ""
    def stop_monitor():
        execute(*inside,"sh","-c",'kill -TERM $(cat /tmp/monitor.pid)')
        wait_for(lambda:summary.exists() and summary.name in log("monitor"),15,"observer summary")
        shutil.copyfile(summary,folder/"monitor.json")
        shutil.copyfile(events,folder/"files.csv")
    try:
        caps = output("docker","inspect","--format","{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}",trial)
        cpu,ram = map(int,caps.split())
        meta.update(cpu_nanos=cpu,memory_bytes=ram)
        save()
        if (cpu,ram)!=(2000000000,4294967296) or output(*inside,"printenv","PGDATABASE")!=trial:
            raise RuntimeError("Unexpected resources or trial database")
        launch("python3 -u "+work+"/jobs/04_monitor_freshness.py","monitor")
        wait_for(lambda:"READY baseline=0" in log("monitor"),30,"observer")
        rid = log("monitor").split(" READY")[0].split()[-1]
        summary = ROOT/"evidence"/f"freshness_summary_{rid}.json"
        events = ROOT/"evidence"/f"freshness_{rid}.csv"
        try:
            launch("spark-submit "+work+"/jobs/03_stream_shopper_events.py","spark")
            wait_for(lambda:(landing.parent/"checkpoints/shopper_events_v1/metadata").exists(),120,"query metadata")
            generate(meta,folder,landing)
            save()
            total = read(folder/"truth.json")["batches"]
            def drained():
                n = output(*db,'psql -XAt -U "$POSTGRES_USER" -d "$TRIAL" -c "select count(*) from streaming.source_files"')
                return int(n)==total
            wait_for(drained,600,"backlog to drain")
            time.sleep(2)
        finally:
            stop_monitor()
        with (folder/"reconciliation.log").open("w") as f:
            result = sp.run(inside+["python3",work+"/tests/check_stream.py"],stdout=f,stderr=sp.STDOUT)
        meta["reconciled"] = result.returncode==0
        save()
    finally:
        sp.run(["docker","rm","-f",trial],check=False)
        summarise()
    if not meta.get("reconciled"):
        raise SystemExit("Reconciliation failed. Inspect the trial logs.")


if __name__=="__main__":
    main()

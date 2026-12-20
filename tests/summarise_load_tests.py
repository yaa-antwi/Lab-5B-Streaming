"""Rebuild the evidence table from each independent trial. No Docker calls."""
import csv
import json
import math
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "evidence/load_tests"


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def evaluate(d):
    meta = read(d/"trial.json")
    truth = read(d/"truth.json")
    summary = read(d/"monitor.json")
    with (d/"files.csv").open(encoding="utf-8",newline="") as f:
        records = list(csv.DictReader(f))
    final = {r["source_file"]:r for r in records}
    expected = {r["file"]:r["rows"] for r in truth["files"]}
    problems = []
    if (not expected or len(expected)!=truth["batches"] or sum(expected.values())!=truth["rows"]
            or set(final)!=set(expected) or summary["baseline"] or summary["pending"]
            or summary["observed"]!=len(expected) or summary["committed"]!=len(expected)
            or summary["committed_data_rows"]!=truth["rows"]
            or any(r["run_id"]!=summary["run_id"] for r in records)):
        problems.append("coverage")
    done = [r for r in final.values() if r["status"] in ("PASS","FAIL","INCONCLUSIVE")]
    if len(done)!=len(expected) or any(int(r["data_rows"])!=expected.get(r["source_file"]) for r in done):
        problems.append("file counts")
    if not meta.get("reconciled"):
        problems.append("reconciliation")
    if (meta["cpu_nanos"],meta["memory_bytes"])!=(2000000000,4294967296):
        problems.append("resources")
    if summary["observation_outages"]:
        problems.append("observer outage")
    if not meta.get("generated") or meta["seconds"] < meta["minutes"]*60-1:
        problems.append("incomplete generation")
    times = sorted(float(r["observed_s"]) for r in done)
    upper = max((float(r["upper_s"]) for r in done),default=None)
    if summary["confirmed_breaches"] or any(r["status"]=="FAIL" for r in done):
        verdict = "FAIL"
    elif problems or not times or upper>30 or summary["timing_verdict"]!="PASS" or any(r["status"]!="PASS" for r in done):
        verdict = "INCONCLUSIVE"
    else:
        verdict = "PASS"
    achieved = truth["rows"]/meta["seconds"]
    target = meta["target_eps"]
    return dict(trial=d.name,scenario=meta["scenario"],baseline=meta.get("baseline"),runs=1,
        minutes=meta["minutes"],cpu=meta["cpu_nanos"]/1e9,ram_gib=meta["memory_bytes"]/2**30,
        requested_eps=target,achieved_eps=achieved,delivery_pct=100*achieved/target if target else None,
        files=truth["batches"],rows=truth["rows"],median_s=statistics.median(times) if times else None,
        p95_s=times[math.ceil(.95*len(times))-1] if times else None,worst_s=max(times,default=None),
        max_upper_s=upper,breaches=summary["confirmed_breaches"],peak_pending=summary["peak_pending"],
        pending=len(summary["pending"]),reconciled=meta.get("reconciled",False),
        target_met=verdict,issues=", ".join(problems))


def summarise(base=BASE):
    results = []
    for d in sorted(base.glob("kk5b_*")):
        try:
            results.append(evaluate(d))
        except (OSError,ValueError,KeyError,TypeError,ZeroDivisionError) as exc:
            print(d.name,"INCOMPLETE",type(exc).__name__)
            results.append(dict(trial=d.name,target_met="INCOMPLETE",issues=str(exc)))
    if not results:
        print("No trial evidence yet")
        return
    with (base/"comparison.csv").open("w",newline="",encoding="utf-8") as f:
        w = csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for row in results for k in row)))
        w.writeheader()
        w.writerows(results)
    for r in results:
        print(r["trial"],r["target_met"],r.get("achieved_eps"),r["issues"])


if __name__=="__main__":
    summarise()

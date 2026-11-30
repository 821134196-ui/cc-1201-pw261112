#!/usr/bin/env python3
"""Demo / experiment driver for the external sort operator.

Scenarios
---------
S1  elastic workers: add/remove merge workers while the operator runs.
S2  cancellation boundary: two parallel merges in flight when the manager
    thread exits; a new manager reattaches to the unmerged runs (under a
    constrained disk quota).
S3  tight disk space: quota = 1.35x spilled bytes; the scheduler throttles
    parallelism instead of ever exceeding the quota.
S4  static merge tree vs load-rebalanced tree on skewed runs: per-stage
    read volumes, slowest stage, repeated reads and peak disk.
"""

import os
import random
import shutil
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from extsort import ExternalSortOperator, SortCancelled
from extsort.verify import verify_output

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".demo_data")
ROWS = 200_000
KEYS = 500
MEM_BUDGET = 768 << 10          # 768 KiB per spill buffer
FAN_IN = 4


def mib(n):
    return f"{n / (1 << 20):.2f} MiB"


def gen_input(path, rows=ROWS, keys=KEYS, seed=7):
    rng = random.Random(seed)
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    with open(path, "w", encoding="utf-8") as f:
        for i in range(rows):
            key = f"k{rng.randrange(keys):04d}"
            junk = "".join(rng.choice(alphabet) for _ in range(24))
            f.write(f"{key}\tr{i:07d}-{junk}\n")
    return os.path.getsize(path)


def banner(title):
    print("\n" + "=" * 74)
    print(title)
    print("=" * 74)


def check(label, result):
    status = "OK " if result["ok"] and result["stable"] else "FAIL"
    print(f"  [{status}] {label}: rows={result['rows_out']} "
          f"sorted={result['sorted']} stable={result['stable']} "
          f"exact={result['exact_match']}")
    if not (result["ok"] and result["stable"]):
        raise SystemExit(f"verification failed: {label}: {result}")


def print_report(rep, label):
    print(f"\n  --- {label} ---")
    print(f"  runs spilled : {rep['runs_spilled']}  (spill bytes {mib(rep['spill_bytes'])})")
    if rep["run_sizes"]:
        sizes = rep["run_sizes"]
        print(f"  run sizes   : min {mib(min(sizes))} / max {mib(max(sizes))}")
    print(f"  merges      : {rep['merges']}")
    print(f"  total read  : {mib(rep['total_read'])}  "
          f"(amplification {rep['read_amplification']:.2f}x)")
    print(f"  repeated rd : {mib(rep['repeated_reads'])}  "
          f"(bytes read beyond one full pass)")
    for lvl, st in rep["levels"].items():
        mark = ""
        if rep["slowest_stage_wall"] is not None and int(lvl) == rep["slowest_stage_wall"]:
            mark = "  <-- slowest stage (wall)"
        print(f"    level {lvl}: {st['tasks']:2d} merges, read {mib(st['bytes_read']):>10}, "
              f"wall {st['wall_ms']:8.1f} ms{mark}")
    if rep["quota"]:
        print(f"  peak disk   : {mib(rep['peak_disk'])}  (quota {mib(rep['quota'])})")
    else:
        print(f"  peak disk   : {mib(rep['peak_disk'])}")


# ---------------------------------------------------------------------------
def scenario_elastic(input_path, out_path):
    banner("S1  elastic workers: scale 1 -> 4 -> 0 -> 3 during the merge phase")
    work = os.path.join(DATA, "s1")
    commits = {"n": 0}

    def on_commit(rec, op):
        commits["n"] += 1
        n = commits["n"]
        if n == 1:
            print(f"  commit #{n}: scaling workers 1 -> 4")
            op.set_workers(4)
        elif n == 2:
            print(f"  commit #{n}: scaling workers 4 -> 0 (full pause)")
            op.set_workers(0)
            threading.Timer(0.6, lambda: (print("  resume: scaling workers 0 -> 3"),
                                          op.set_workers(3))).start()

    op = ExternalSortOperator(work, mem_budget=MEM_BUDGET, fan_in=FAN_IN,
                              workers=1, policy="rebalanced",
                              hooks={"on_commit": on_commit})
    t0 = time.time()
    rep = op.sort(input_path, out_path)
    wall = time.time() - t0
    worker_events = [(e["event"], e.get("target")) for e in rep["events"]
                     if e["event"] == "workers"]
    print(f"  worker target changes: {worker_events}")
    print(f"  wall time: {wall:.2f}s")
    print_report(rep, "elastic run")
    check("elastic", verify_output(input_path, out_path))


# ---------------------------------------------------------------------------
def scenario_cancel(input_path, out_path):
    banner("S2  cancellation boundary: 2 parallel merges in flight when the "
           "manager exits; reattach and finish (quota 1.8x)")
    work = os.path.join(DATA, "s2")
    state = {"rows": {}, "aborted_inputs": None}

    def on_rows(task_id, rows, op):
        state["rows"][task_id] = rows
        # cancel once two merge tasks are both mid-flight (>= 300 rows written)
        if sum(1 for r in state["rows"].values() if r >= 300) >= 2:
            state["aborted_inputs"] = [t["inputs"] for t in op.inflight_tasks()]
            op.cancel()

    # phase 1: spill + start merging under a constrained quota, then "crash"
    op = ExternalSortOperator(work, mem_budget=MEM_BUDGET, fan_in=FAN_IN,
                              workers=2, policy="rebalanced",
                              hooks={"on_rows": on_rows})
    manager = threading.Thread(target=lambda: _run_quiet(op, input_path, out_path),
                               name="manager-1")
    manager.start()
    manager.join()
    rep1 = op.report()
    live = op.manifest.live_runs()
    print(f"  manager-1 exited (cancelled). phase={rep1['phase']}, "
          f"unmerged runs left on disk: {len(live)}")
    print(f"  merges committed before cancel: {rep1['merges']}")
    print(f"  in-flight merges crossing the cancel boundary: "
          f"{state['aborted_inputs']}")
    tmps = sorted(p.name for p in op.runs_dir.glob("*.tmp"))
    print(f"  partial *.tmp files left behind: {tmps}")

    # tighten the quota before resuming: 1.8x the bytes still on disk
    quota = int(sum(r["bytes"] for r in live) * 1.8)

    # phase 2: a brand-new manager reattaches to the same work dir
    op2 = ExternalSortOperator(work, mem_budget=MEM_BUDGET, fan_in=FAN_IN,
                               workers=2, policy="rebalanced", quota_bytes=quota)
    rep2 = op2.sort(input_path, out_path)
    events = [(e["event"], e.get("orphans_removed", e.get("target", "")))
              for e in rep2["events"] if e["event"] in ("recover", "cancel", "done")]
    print(f"  manager-2 events: {events}")
    print(f"  merges committed after reattach: "
          f"{rep2['merges'] - rep1['merges']}")
    if state["aborted_inputs"]:
        log = op2.manifest.data["merge_log"]
        flat = {rid for grp in state["aborted_inputs"] for rid in grp}
        covered = {rid for m in log for rid in m["inputs"]} & flat
        print(f"  aborted runs re-merged after recovery: {sorted(covered)}")
    print_report(rep2, "after reattach")
    print(f"  quota respected: peak {mib(rep2['peak_disk'])} <= {mib(quota)}")
    assert rep2["peak_disk"] <= quota, "quota exceeded!"
    check("cancel+reattach", verify_output(input_path, out_path))


def _run_quiet(op, input_path, out_path):
    try:
        op.sort(input_path, out_path)
    except SortCancelled:
        pass


# ---------------------------------------------------------------------------
def scenario_quota(input_path, out_path):
    banner("S3  tight disk space: quota = 1.35x spilled bytes, parallelism "
           "is throttled, quota never exceeded")
    work = os.path.join(DATA, "s3")
    # spill first with an effectively unlimited quota to learn the spill size
    op = ExternalSortOperator(work, mem_budget=MEM_BUDGET, fan_in=FAN_IN,
                              workers=4, policy="rebalanced")
    # pre-spill via a cancelled run would be wasteful; instead set the limit
    # right after the spill phase using a hook on the first merge submit.
    state = {"set": False}

    def on_task_submit(task, op):
        if not state["set"]:
            committed = op.quota.committed
            limit = int(committed * 1.35)
            op.quota.set_limit(limit)
            state["set"] = True
            print(f"  spill committed {mib(committed)}; tightening quota to "
                  f"{mib(limit)} (1.35x)")

    op.hooks = {"on_task_submit": on_task_submit}
    rep = op.sort(input_path, out_path)
    limit = op.quota.limit
    print_report(rep, "tight-quota run")
    print(f"  quota respected: peak {mib(rep['peak_disk'])} <= {mib(limit)}")
    assert rep["peak_disk"] <= limit, "quota exceeded!"
    check("tight quota", verify_output(input_path, out_path))


# ---------------------------------------------------------------------------
def scenario_policies(input_path, out_static, out_rebal):
    banner("S4  static merge tree vs load-rebalanced tree (skewed run sizes)")
    # skewed spill budgets -> run sizes from 128 KiB to 1 MiB
    pattern = [n << 10 for n in
               (128, 256, 128, 512, 128, 1024, 256, 128, 512, 128, 256, 768)]
    base = os.path.join(DATA, "s4-base")
    op = ExternalSortOperator(base, mem_budget=MEM_BUDGET, fan_in=FAN_IN,
                              spill_budget_pattern=pattern)
    # spill only: cancel right after the spill phase via a hook
    class StopAfterSpill(Exception):
        pass
    orig = op._merge_phase
    op._merge_phase = lambda *a: (_ for _ in ()).throw(StopAfterSpill())
    try:
        op.sort(input_path, os.path.join(DATA, "s4-unused.out"))
    except StopAfterSpill:
        pass
    op._merge_phase = orig
    runs = op.manifest.live_runs()
    sizes = ", ".join("%dK" % (r["bytes"] // 1024) for r in runs)
    print(f"  spilled {len(runs)} runs, sizes: {sizes}")

    results = {}
    for policy in ("static", "rebalanced"):
        work = os.path.join(DATA, f"s4-{policy}")
        op.clone_to(work)  # consistent snapshot of the spilled runs
        op2 = ExternalSortOperator(work, mem_budget=MEM_BUDGET, fan_in=FAN_IN,
                                   workers=3, policy=policy)
        out = out_static if policy == "static" else out_rebal
        t0 = time.time()
        rep = op2.sort(input_path, out)
        results[policy] = (rep, time.time() - t0, op2.manifest.data["merge_log"])
        check(policy, verify_output(input_path, out))

    def heaviest_intermediate(merge_log):
        """Heaviest merge stage excluding the level of the FINAL task."""
        final_level = max(m["level"] for m in merge_log if m["output"] == "FINAL")
        per_level = {}
        for m in merge_log:
            if m["level"] == final_level:
                continue
            per_level.setdefault(m["level"], 0)
            per_level[m["level"]] += m["bytes_read"]
        if not per_level:
            return None, 0
        lvl = max(per_level, key=per_level.get)
        return lvl, per_level[lvl]

    print("\n  {:<12} {:>8} {:>10} {:>12} {:>18} {:>10} {:>10}".format(
        "policy", "merges", "total read", "repeated rd", "heaviest interm.",
        "peak disk", "wall"))
    for policy, (rep, wall, log) in results.items():
        ilvl, ibytes = heaviest_intermediate(log)
        print("  {:<12} {:>8} {:>10} {:>12} {:>6} {:>11} {:>10} {:>8.2f}s".format(
            policy, rep["merges"], mib(rep["total_read"]),
            mib(rep["repeated_reads"]),
            f"L{ilvl}", mib(ibytes),
            mib(rep["peak_disk"]), wall))
    print("\n  per-stage read volumes:")
    levels = sorted({int(l) for rep, _, _ in results.values() for l in rep["levels"]})
    for l in levels:
        row = f"    level {l}: "
        for policy, (rep, _, _log) in results.items():
            st = rep["levels"].get(str(l))
            row += f"{policy}={mib(st['bytes_read']) if st else '-':>10}   "
        print(row)
    s, r = results["static"][0], results["rebalanced"][0]
    saved = s["repeated_reads"] - r["repeated_reads"]
    print(f"\n  rebalancing saves {mib(saved)} of repeated reads "
          f"({100.0 * saved / max(1, s['repeated_reads']):.1f}% of static's)")


# ---------------------------------------------------------------------------
def main():
    shutil.rmtree(DATA, ignore_errors=True)
    os.makedirs(DATA)
    input_path = os.path.join(DATA, "input.tsv")
    size = gen_input(input_path)
    print(f"input: {ROWS} rows, {KEYS} distinct keys, {mib(size)} "
          f"(heavy key duplication to exercise stability)")

    scenario_elastic(input_path, os.path.join(DATA, "s1.out"))
    scenario_cancel(input_path, os.path.join(DATA, "s2.out"))
    scenario_quota(input_path, os.path.join(DATA, "s3.out"))
    scenario_policies(input_path, os.path.join(DATA, "s4-static.out"),
                      os.path.join(DATA, "s4-rebalanced.out"))
    banner("all scenarios passed")


if __name__ == "__main__":
    main()

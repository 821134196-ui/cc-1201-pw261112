#!/usr/bin/env python3
"""Correctness tests for the external sort operator."""

import os
import random
import shutil
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from extsort import ExternalSortOperator, QuotaExceeded, SortCancelled
from extsort.verify import verify_output


def gen_input(path, rows, keys, seed=1):
    rng = random.Random(seed)
    with open(path, "w", encoding="utf-8") as f:
        for i in range(rows):
            f.write(f"k{rng.randrange(keys):04d}\tr{i:07d}-x{rng.randrange(1 << 30)}\n")
    return path


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="extsort-test-")
        self.input = os.path.join(self.dir, "input.tsv")
        self.output = os.path.join(self.dir, "out.tsv")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def work(self, name="w"):
        return os.path.join(self.dir, name)

    def assertSortedStable(self):
        res = verify_output(self.input, self.output)
        self.assertTrue(res["sorted"], res)
        self.assertTrue(res["stable"], res)
        self.assertTrue(res["exact_match"], res)
        self.assertEqual(res["rows_in"], res["rows_out"])


class TestBasic(Base):
    def test_empty_input(self):
        open(self.input, "w").close()
        ExternalSortOperator(self.work()).sort(self.input, self.output)
        self.assertSortedStable()

    def test_in_memory_fast_path(self):
        gen_input(self.input, 500, 50)
        rep = ExternalSortOperator(self.work(), mem_budget=1 << 20).sort(
            self.input, self.output)
        self.assertEqual(rep["runs_spilled"], 0)
        self.assertSortedStable()

    def test_spill_and_merge(self):
        gen_input(self.input, 20_000, 200)
        rep = ExternalSortOperator(self.work(), mem_budget=64 << 10,
                                   fan_in=3).sort(self.input, self.output)
        self.assertGreater(rep["runs_spilled"], 3)
        self.assertGreater(rep["total_read"], 0)
        self.assertSortedStable()

    def test_heavy_duplicates_are_stable(self):
        gen_input(self.input, 10_000, 3)  # only 3 distinct keys
        ExternalSortOperator(self.work(), mem_budget=64 << 10).sort(
            self.input, self.output)
        self.assertSortedStable()

    def test_payloads_with_tabs(self):
        with open(self.input, "w") as f:
            for i in range(3000):
                f.write(f"k{i % 7:02d}\tr{i:07d}-with\ttabs\tinside\n")
        ExternalSortOperator(self.work(), mem_budget=32 << 10).sort(
            self.input, self.output)
        res = verify_output(self.input, self.output)
        self.assertTrue(res["exact_match"], res)


class TestElasticWorkers(Base):
    def test_add_and_remove_workers_mid_run(self):
        gen_input(self.input, 20_000, 200)
        commits = {"n": 0}
        seen_targets = []

        def on_commit(rec, op):
            commits["n"] += 1
            if commits["n"] == 1:
                op.set_workers(4)
            elif commits["n"] == 3:
                op.set_workers(1)

        def on_workers(n, op):
            seen_targets.append(n)

        op = ExternalSortOperator(self.work(), mem_budget=48 << 10, workers=1,
                                  hooks={"on_commit": on_commit,
                                         "on_workers": on_workers})
        op.sort(self.input, self.output)
        self.assertIn(4, seen_targets)
        self.assertIn(1, seen_targets)
        self.assertSortedStable()

    def test_full_pause_and_resume(self):
        gen_input(self.input, 15_000, 100)

        def on_commit(rec, op):
            if op.inflight_count() >= 0 and not getattr(op, "_paused", False):
                op._paused = True
                op.set_workers(0)
                threading.Timer(0.3, lambda: op.set_workers(2)).start()

        op = ExternalSortOperator(self.work(), mem_budget=48 << 10, workers=2,
                                  hooks={"on_commit": on_commit})
        op.sort(self.input, self.output)
        self.assertSortedStable()


class TestCancelAndRecovery(Base):
    def _run_until_cancel(self, work, workers=2):
        state = {"rows": {}, "aborted": None}

        def on_rows(task_id, rows, op):
            state["rows"][task_id] = rows
            if sum(1 for r in state["rows"].values() if r >= 200) >= 2:
                state["aborted"] = [t["inputs"] for t in op.inflight_tasks()]
                op.cancel()

        op = ExternalSortOperator(work, mem_budget=48 << 10, workers=workers,
                                  hooks={"on_rows": on_rows}, row_check=128)
        err = None

        def run():
            nonlocal err
            try:
                op.sort(self.input, self.output)
            except SortCancelled as e:
                err = e

        manager = threading.Thread(target=run, name="manager-1")
        manager.start()
        manager.join(30)
        self.assertFalse(manager.is_alive(), "manager thread did not exit")
        self.assertIsInstance(err, SortCancelled)
        return op, state

    def test_two_parallel_merges_cross_cancel_boundary(self):
        gen_input(self.input, 20_000, 200)
        work = self.work()
        op1, state = self._run_until_cancel(work)

        # the cancellation boundary really had two parallel merges in flight
        self.assertIsNotNone(state["aborted"])
        self.assertEqual(len(state["aborted"]), 2)
        # runs were spilled and left unmerged when the manager exited
        live_before = op1.manifest.live_runs()
        self.assertGreater(len(live_before), 1)
        self.assertEqual(op1.manifest.data["phase"], "merging")
        # partial merge outputs are still on disk (crash-like)
        self.assertTrue(any(p.endswith(".tmp")
                            for p in os.listdir(op1.runs_dir)))

        # a new manager reattaches to the unmerged runs and finishes
        op2 = ExternalSortOperator(work, mem_budget=48 << 10, workers=2)
        rep = op2.sort(self.input, self.output)
        self.assertSortedStable()

        # orphans were cleaned, aborted merges were redone after recovery
        events = [e["event"] for e in rep["events"]]
        self.assertIn("recover", events)
        recover = next(e for e in rep["events"] if e["event"] == "recover")
        self.assertTrue(recover["orphans_removed"])
        flat = {rid for grp in state["aborted"] for rid in grp}
        merged_after = {rid for m in op2.manifest.data["merge_log"]
                        for rid in m["inputs"]}
        self.assertTrue(flat <= merged_after,
                        f"aborted runs {flat} not re-merged: {merged_after}")

    def test_reattach_validates_input_fingerprint(self):
        gen_input(self.input, 20_000, 200)
        work = self.work()
        op1, _ = self._run_until_cancel(work)
        other = os.path.join(self.dir, "other.tsv")
        gen_input(other, 5_000, 50, seed=99)
        op2 = ExternalSortOperator(work)
        with self.assertRaises(Exception):
            op2.sort(other, self.output)

    def test_recover_without_inflight_merges(self):
        # cancel before any merge starts: pure spill-then-exit, then resume
        gen_input(self.input, 10_000, 100)
        work = self.work()

        def on_task_submit(task, op):
            op.cancel()

        op = ExternalSortOperator(work, mem_budget=48 << 10, workers=2,
                                  hooks={"on_task_submit": on_task_submit})
        with self.assertRaises(SortCancelled):
            op.sort(self.input, self.output)
        op2 = ExternalSortOperator(work, mem_budget=48 << 10, workers=2)
        op2.sort(self.input, self.output)
        self.assertSortedStable()


class TestQuota(Base):
    def test_tight_quota_is_never_exceeded(self):
        gen_input(self.input, 20_000, 200)
        state = {"limit": None}

        def on_task_submit(task, op):
            if state["limit"] is None:
                state["limit"] = int(op.quota.committed * 1.35)
                op.quota.set_limit(state["limit"])

        op = ExternalSortOperator(self.work(), mem_budget=48 << 10, workers=4,
                                  hooks={"on_task_submit": on_task_submit})
        rep = op.sort(self.input, self.output)
        self.assertIsNotNone(state["limit"])
        self.assertLessEqual(rep["peak_disk"], state["limit"])
        self.assertSortedStable()

    def test_impossible_quota_raises_not_deadlocks(self):
        gen_input(self.input, 8_000, 100)
        op = ExternalSortOperator(self.work(), mem_budget=48 << 10, workers=2)
        # spill normally, then set a quota below the committed bytes
        orig = op._merge_phase

        def tighten_then_merge(output_path):
            op.quota.set_limit(op.quota.committed // 2)
            orig(output_path)

        op._merge_phase = tighten_then_merge
        with self.assertRaises(QuotaExceeded):
            op.sort(self.input, self.output)


class TestPolicies(Base):
    def test_rebalanced_reads_less_than_static_on_skewed_runs(self):
        gen_input(self.input, 20_000, 200)
        pattern = [n << 10 for n in (16, 32, 16, 64, 16, 128, 32, 16, 64, 16)]
        base = self.work("base")
        op = ExternalSortOperator(base, mem_budget=64 << 10,
                                  spill_budget_pattern=pattern)

        class Stop(Exception):
            pass

        op._merge_phase = lambda *a: (_ for _ in ()).throw(Stop())
        try:
            op.sort(self.input, self.output)
        except Stop:
            pass
        self.assertGreater(len(op.manifest.live_runs()), 4)

        reps = {}
        for policy in ("static", "rebalanced"):
            work = self.work(policy)
            op.clone_to(work)
            out = os.path.join(self.dir, f"out-{policy}.tsv")
            op2 = ExternalSortOperator(work, fan_in=3, workers=2,
                                       policy=policy)
            reps[policy] = op2.sort(self.input, out)
            res = verify_output(self.input, out)
            self.assertTrue(res["exact_match"], (policy, res))
        self.assertLessEqual(reps["rebalanced"]["repeated_reads"],
                             reps["static"]["repeated_reads"])
        self.assertLessEqual(reps["rebalanced"]["total_read"],
                             reps["static"]["total_read"])


if __name__ == "__main__":
    unittest.main(verbosity=2)

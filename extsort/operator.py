"""External sort operator with elastic workers, crash recovery and quota-aware merging.

Design notes
------------
Run files
    Spilled runs live in ``<work_dir>/runs/run-NNNNN.run``.  Each line is
    ``esc(key) TAB seq TAB esc(payload)`` where ``seq`` is a global monotonic
    sequence number assigned in input order.  Sorting and merging compare
    ``(key, seq)`` which makes the sort *stable*: equal keys keep their
    original input order no matter how runs are re-grouped across merges.

Manifest / recovery
    ``<work_dir>/manifest.json`` is the only source of truth.  It is updated
    atomically (tmp file + fsync + os.replace) and records the spill/merge
    phase, every live run, and the full spill/merge logs (segmentation and
    read volumes survive a manager exit).  A merge commits in this order:
    write ``*.tmp`` -> fsync -> rename to ``*.run`` -> manifest commit ->
    delete input runs.  A crash anywhere leaves a consistent state; recovery
    simply deletes every file in the runs dir that the manifest does not
    reference (orphan ``*.tmp`` / ``*.run``) and resumes scheduling merges
    for the runs that are still unmerged.

Elastic workers
    A worker pool whose target size can be changed at any time.  Shrinking is
    graceful: a worker retires after its current task.  In-flight tasks are
    never lost; queued tasks simply wait for the remaining workers.

Disk quota
    ``DiskQuota`` tracks ``committed`` bytes (runs referenced by the manifest)
    plus ``reserved`` bytes (merge outputs being written).  A merge may only
    start when ``committed + reserved + estimate <= limit``.  The final merge
    is exempt because its output goes to the result path, not the spill area.
    If no pair of runs can ever fit the headroom the operator raises
    ``QuotaExceeded`` instead of deadlocking.

Merge policies
    ``static``     - classic fixed tree: group runs of the lowest level in
                     run-id order, fan-in is fixed.  Run sizes are ignored.
    ``rebalanced`` - load-aware: always merge the fan-in smallest available
                     runs (Huffman-style greedy), shrinking the fan-in when
                     the quota headroom does not fit a full group.  This
                    rebalances the tree around skewed run sizes (e.g. after
                     a crash left runs of mixed levels) and lowers both
                     repeated reads and the heaviest merge stage.
"""

from __future__ import annotations

import heapq
import itertools
import json
import math
import os
import queue
import shutil
import threading
import time
import zlib
from pathlib import Path

MANIFEST_NAME = "manifest.json"
RUNS_DIR = "runs"


class SortCancelled(Exception):
    """Raised when the operator is cancelled; on-disk state stays resumable."""


class QuotaExceeded(Exception):
    """Raised when the disk quota cannot ever fit the next required merge."""


class RecoveryError(Exception):
    """Raised when the on-disk state cannot be reconciled with the request."""


# --------------------------------------------------------------------------
# small helpers
# --------------------------------------------------------------------------

_ESCAPES = {"\\": "\\\\", "\t": "\\t", "\n": "\\n", "\r": "\\r"}
_UNESCAPES = {"t": "\t", "n": "\n", "r": "\r", "\\": "\\"}


def esc(s: str) -> str:
    for k, v in _ESCAPES.items():
        s = s.replace(k, v)
    return s


def unesc(s: str) -> str:
    out = []
    i = 0
    while i < len(s):
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            out.append(_UNESCAPES.get(s[i + 1], s[i + 1]))
            i += 2
        else:
            out.append(c)
            i += 1
    return "".join(out)


def _fsync_dir(path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def fingerprint_input(path) -> dict:
    """Cheap content fingerprint used to validate a reattach."""
    h = 0
    size = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            h = zlib.crc32(chunk, h)
            size += len(chunk)
    return {"size": size, "crc32": h}


# --------------------------------------------------------------------------
# manifest
# --------------------------------------------------------------------------

class Manifest:
    """Atomic, crash-safe record of runs, logs and phase."""

    def __init__(self, work_dir):
        self.work_dir = Path(work_dir)
        self.path = self.work_dir / MANIFEST_NAME
        self.lock = threading.RLock()
        self.data = None

    def exists(self) -> bool:
        return self.path.exists()

    def load(self) -> None:
        with self.lock:
            self.data = json.loads(self.path.read_text())

    def init_new(self, input_meta: dict) -> None:
        with self.lock:
            self.data = {
                "version": 1,
                "phase": "spilling",
                "input": input_meta,
                "next_run_id": 0,
                "next_task_id": 0,
                "runs": {},
                "spill_log": [],
                "merge_log": [],
                "events": [],
            }
            self.save()

    def save(self) -> None:
        with self.lock:
            tmp = self.work_dir / (MANIFEST_NAME + ".tmp")
            tmp.write_text(json.dumps(self.data, indent=1))
            fd = os.open(str(tmp), os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, self.path)
            _fsync_dir(self.work_dir)

    # -- mutations (all under lock, all persisted) -------------------------
    def alloc_run_id(self) -> int:
        with self.lock:
            rid = self.data["next_run_id"]
            self.data["next_run_id"] = rid + 1
            return rid

    def alloc_task_id(self) -> int:
        with self.lock:
            tid = self.data["next_task_id"]
            self.data["next_task_id"] = tid + 1
            return tid

    def add_run(self, run: dict) -> None:
        with self.lock:
            self.data["runs"][str(run["id"])] = run
            self.save()

    def live_runs(self) -> list:
        with self.lock:
            return [dict(r) for _, r in sorted(self.data["runs"].items(),
                                               key=lambda kv: int(kv[0]))]

    def log_spill(self, entry: dict) -> None:
        with self.lock:
            self.data["spill_log"].append(entry)
            self.save()

    def commit_merge(self, task: dict, record: dict, new_run: dict) -> None:
        """Atomically replace input runs by the output run and log the merge."""
        with self.lock:
            for rid in task["inputs"]:
                self.data["runs"].pop(str(rid), None)
            self.data["runs"][str(new_run["id"])] = new_run
            self.data["merge_log"].append(record)
            self.save()

    def commit_final(self, task: dict, record: dict) -> None:
        with self.lock:
            for rid in task["inputs"]:
                self.data["runs"].pop(str(rid), None)
            self.data["merge_log"].append(record)
            self.save()

    def set_phase(self, phase: str) -> None:
        with self.lock:
            self.data["phase"] = phase
            self.save()

    def log_event(self, kind: str, detail: dict) -> None:
        with self.lock:
            self.data["events"].append(
                {"event": kind, "ts": round(time.time(), 3), **detail})
            self.save()


# --------------------------------------------------------------------------
# disk quota
# --------------------------------------------------------------------------

class _Reservation:
    __slots__ = ("est", "open")

    def __init__(self, est):
        self.est = est
        self.open = True


class DiskQuota:
    """Accounts spill bytes (committed) and in-flight merge outputs (reserved)."""

    def __init__(self, limit):
        self.limit = limit
        self.committed = 0
        self.reserved = 0
        self.peak = 0
        self.cond = threading.Condition()

    def used(self) -> int:
        return self.committed + self.reserved

    def _touch(self) -> None:
        if self.used() > self.peak:
            self.peak = self.used()

    def set_limit(self, limit) -> None:
        with self.cond:
            self.limit = limit
            self.cond.notify_all()

    def add_committed(self, n: int) -> None:
        with self.cond:
            if self.committed + self.reserved + n > self.limit:
                raise QuotaExceeded(
                    f"spilling {n} bytes would exceed disk quota "
                    f"(used={self.used()} limit={self.limit})")
            self.committed += n
            self._touch()

    def drop_committed(self, n: int) -> None:
        with self.cond:
            self.committed = max(0, self.committed - n)
            self.cond.notify_all()

    def reserve(self, n: int, cancel_event: threading.Event) -> _Reservation:
        with self.cond:
            while self.committed + self.reserved + n > self.limit:
                if cancel_event.is_set():
                    raise SortCancelled("cancelled while waiting for disk quota")
                self.cond.wait(0.05)
            self.reserved += n
            self._touch()
            return _Reservation(n)

    def commit_reservation(self, res: _Reservation, actual_out: int, freed: int) -> None:
        with self.cond:
            if res.open:
                res.open = False
                self.reserved -= res.est
            self.committed = max(0, self.committed + actual_out - freed)
            self._touch()
            self.cond.notify_all()

    def abort_reservation(self, res: _Reservation) -> None:
        with self.cond:
            if res.open:
                res.open = False
                self.reserved -= res.est
            self.cond.notify_all()


# --------------------------------------------------------------------------
# worker pool (elastic)
# --------------------------------------------------------------------------

class WorkerPool:
    """Threads that can be added/removed at runtime.

    Shrinking is graceful: a worker checks the desired size between tasks and
    retires itself; the task it was running is always finished first.
    """

    def __init__(self, handler, on_change=None):
        self.handler = handler
        self.on_change = on_change
        self.q: "queue.Queue" = queue.Queue()
        self.lock = threading.Lock()
        self.workers: dict[int, threading.Thread] = {}
        self.desired = 0
        self.next_id = 0

    def set_workers(self, n: int) -> None:
        with self.lock:
            self.desired = max(0, n)
            while len(self.workers) < self.desired:
                wid = self.next_id
                self.next_id += 1
                t = threading.Thread(target=self._loop, args=(wid,),
                                     name=f"merge-worker-{wid}", daemon=True)
                self.workers[wid] = t
                t.start()
        if self.on_change:
            self.on_change(self.desired)

    def count(self) -> int:
        with self.lock:
            return len(self.workers)

    def submit(self, task) -> None:
        self.q.put(task)

    def shutdown(self, timeout: float = 30.0) -> None:
        """Scale to zero and wait until every worker actually retired."""
        self.set_workers(0)
        deadline = time.time() + timeout
        for t in list(self.workers.values()):
            t.join(max(0.05, deadline - time.time()))

    def _loop(self, wid: int) -> None:
        while True:
            with self.lock:
                if wid not in self.workers:
                    return
                if len(self.workers) > self.desired:
                    del self.workers[wid]
                    retire = True
                else:
                    retire = False
            if retire:
                if self.on_change:
                    self.on_change(self.desired)
                return
            try:
                task = self.q.get(timeout=0.1)
            except queue.Empty:
                continue
            self.handler(task)


# --------------------------------------------------------------------------
# run file reader
# --------------------------------------------------------------------------

class _RunReader:
    def __init__(self, path):
        self.f = open(path, "rb")
        self.bytes_read = 0

    def next(self):
        line = self.f.readline()
        if not line:
            return None
        self.bytes_read += len(line)
        key, seq, payload = line.decode("utf-8").rstrip("\n").split("\t", 2)
        return (unesc(key), int(seq), unesc(payload))

    def close(self):
        try:
            self.f.close()
        except Exception:
            pass


# --------------------------------------------------------------------------
# the operator
# --------------------------------------------------------------------------

class ExternalSortOperator:
    """External merge-sort operator.

    Parameters
    ----------
    work_dir : spill area (runs + manifest).  If a manifest exists, the
        operator reattaches to the previous manager's unmerged runs.
    mem_budget : bytes of row data buffered before spilling a run.
    fan_in : maximum merge fan-in.
    workers : initial number of merge worker threads (elastic at runtime).
    policy : "static" (fixed merge tree) or "rebalanced" (load-aware).
    quota_bytes : disk quota for the spill area (None = unlimited, still
        tracked so peak usage is reported).
    spill_budget_pattern : optional list of per-run spill budgets (bytes),
        cycled; simulates memory pressure and produces skewed run sizes.
    hooks : optional callbacks: on_task_submit/on_task_start(task, op),
        on_rows(task_id, rows, op), on_commit(record, op),
        on_inflight(n, op), on_workers(n, op).
    row_check : rows between cancellation checks inside a merge.
    """

    def __init__(self, work_dir, *, mem_budget=1 << 20, fan_in=4, workers=2,
                 policy="rebalanced", quota_bytes=None,
                 spill_budget_pattern=None, hooks=None, row_check=512):
        assert policy in ("static", "rebalanced")
        self.work_dir = Path(work_dir)
        self.runs_dir = self.work_dir / RUNS_DIR
        self.mem_budget = mem_budget
        self.fan_in = max(2, fan_in)
        self.policy = policy
        self.spill_budget_pattern = spill_budget_pattern
        self.hooks = hooks or {}
        self.row_check = row_check
        self._initial_workers = max(0, workers)

        self.manifest = Manifest(self.work_dir)
        self.quota = DiskQuota(quota_bytes if quota_bytes else math.inf)
        self._cancel = threading.Event()
        self.done_q: "queue.Queue" = queue.Queue()
        self.pool = WorkerPool(self._exec_merge_guarded,
                               on_change=self._on_workers_changed)
        self._inflight: dict[int, dict] = {}
        self._inflight_lock = threading.Lock()

    # -- public control ----------------------------------------------------
    def cancel(self) -> None:
        self._cancel.set()

    def set_workers(self, n: int) -> None:
        self.pool.set_workers(n)

    def inflight_count(self) -> int:
        with self._inflight_lock:
            return len(self._inflight)

    def inflight_tasks(self) -> list:
        with self._inflight_lock:
            return [dict(t) for t in self._inflight.values()]

    def clone_to(self, dst_dir) -> None:
        """Consistent point-in-time copy of the spill state.

        The operator must be idle (no merges running).  The manifest is
        written from the in-memory authoritative copy and run files are
        immutable, so the clone is exact without stopping the world.
        """
        dst = Path(dst_dir)
        (dst / RUNS_DIR).mkdir(parents=True, exist_ok=True)
        with self.manifest.lock:
            data = json.loads(json.dumps(self.manifest.data))
            for r in data["runs"].values():
                src = self.runs_dir / r["path"]
                # tolerate flaky filesystems where a just-renamed file is
                # momentarily invisible to stat/open (observed on 9p/drvfs)
                for attempt in range(50):
                    try:
                        shutil.copyfile(src, dst / RUNS_DIR / r["path"])
                        break
                    except FileNotFoundError:
                        if attempt == 49:
                            raise
                        time.sleep(0.02)
            (dst / MANIFEST_NAME).write_text(json.dumps(data, indent=1))

    # -- hooks -------------------------------------------------------------
    def _hook(self, name, *args):
        fn = self.hooks.get(name)
        if fn:
            fn(*args, self)

    def _on_workers_changed(self, n):
        if self.manifest.data is not None:
            try:
                self.manifest.log_event("workers", {"target": n})
            except Exception:
                pass
        self._hook("on_workers", n)

    # -- main entry --------------------------------------------------------
    def sort(self, input_path, output_path) -> dict:
        input_path = str(input_path)
        output_path = str(output_path)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.runs_dir.mkdir(exist_ok=True)

        recovered = False
        if self.manifest.exists():
            self.manifest.load()
            meta = fingerprint_input(input_path)
            stored = self.manifest.data.get("input", {})
            if (meta["size"], meta["crc32"]) != (stored.get("size"), stored.get("crc32")):
                raise RecoveryError(
                    "input fingerprint mismatch: refusing to attach to "
                    f"{self.work_dir} (stored={stored}, current={meta})")
            removed = self._recover_cleanup()
            self.manifest.log_event("recover", {"orphans_removed": removed})
            recovered = True
        else:
            self.manifest.init_new(fingerprint_input(input_path))

        if recovered:
            # adopt bytes of the runs the previous manager left behind
            with self.quota.cond:
                self.quota.committed = sum(r["bytes"] for r in self.manifest.live_runs())
                self.quota._touch()

        try:
            phase = self.manifest.data["phase"]
            if phase == "spilling":
                if recovered:
                    self._reset_spill()
                self._spill(input_path, output_path)
            if self.manifest.data["phase"] == "merging":
                self._merge_phase(output_path)
        except BaseException:
            # wake workers blocked in quota.reserve so the pool can shut down
            self._cancel.set()
            raise
        finally:
            # join the pool: a returning/raising manager must not leave
            # workers behind that could still commit to the manifest while
            # a new manager attaches to the same work dir
            self.pool.shutdown()
        return self.report()

    # -- recovery ------------------------------------------------------------
    def _recover_cleanup(self) -> list:
        live = {r["path"] for r in self.manifest.live_runs()}
        removed = []
        if self.runs_dir.exists():
            for p in sorted(self.runs_dir.glob("*")):
                if p.name not in live:
                    p.unlink()
                    removed.append(p.name)
        stale = self.work_dir / (MANIFEST_NAME + ".tmp")
        if stale.exists():
            stale.unlink()
            removed.append(stale.name)
        return removed

    def _reset_spill(self) -> None:
        """Crash happened mid-spill: runs are discarded and spilling restarts."""
        for r in self.manifest.live_runs():
            try:
                (self.runs_dir / r["path"]).unlink()
            except OSError:
                pass
        with self.manifest.lock:
            n = len(self.manifest.data["runs"])
            self.manifest.data["runs"] = {}
            discarded = self.manifest.data["spill_log"]
            self.manifest.data["spill_log"] = []
        with self.quota.cond:
            self.quota.committed = 0
        self.manifest.log_event("spill_reset",
                                {"discarded_runs": n, "discarded_spills": discarded})

    # -- spill phase ---------------------------------------------------------
    def _spill(self, input_path: str, output_path: str) -> None:
        budgets = (itertools.cycle(self.spill_budget_pattern)
                   if self.spill_budget_pattern
                   else itertools.repeat(self.mem_budget))
        budget = next(budgets)
        buf: list[tuple[str, int, str]] = []
        buf_bytes = 0
        seq = 0
        flushed = 0
        with open(input_path, "rb") as f:
            for raw in f:
                if self._cancel.is_set():
                    self.manifest.log_event("cancel", {"phase": "spilling"})
                    raise SortCancelled("cancelled during spill")
                line = raw.decode("utf-8").rstrip("\n")
                key, _, payload = line.partition("\t")
                buf.append((key, seq, payload))
                seq += 1
                buf_bytes += len(esc(key)) + len(esc(payload)) + len(str(seq)) + 3
                if buf_bytes >= budget:
                    self._flush_run(buf)
                    flushed += 1
                    buf, buf_bytes = [], 0
                    budget = next(budgets)
        if flushed == 0:
            # fast path: everything fits in memory, no run files at all
            buf.sort(key=lambda r: (r[0], r[1]))
            self._write_output(buf, output_path)
            self.manifest.log_event("in_memory_sort", {"rows": len(buf)})
            self.manifest.set_phase("done")
            return
        if buf:
            self._flush_run(buf)
        self.manifest.set_phase("merging")

    def _flush_run(self, buf) -> None:
        buf.sort(key=lambda r: (r[0], r[1]))
        rid = self.manifest.alloc_run_id()
        final = self.runs_dir / f"run-{rid:05d}.run"
        tmp = self.runs_dir / (final.name + ".tmp")
        nbytes = 0
        with open(tmp, "wb") as f:
            for key, seq, payload in buf:
                b = f"{esc(key)}\t{seq}\t{esc(payload)}\n".encode("utf-8")
                f.write(b)
                nbytes += len(b)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, final)
        _fsync_dir(self.runs_dir)
        self.quota.add_committed(nbytes)
        self.manifest.add_run({"id": rid, "path": final.name, "rows": len(buf),
                               "bytes": nbytes, "level": 0})
        self.manifest.log_spill({"run": rid, "rows": len(buf), "bytes": nbytes,
                                 "ts": round(time.time(), 3)})

    @staticmethod
    def _write_output(sorted_rows, output_path: str) -> None:
        tmp = output_path + ".tmp"
        with open(tmp, "wb") as f:
            for key, _seq, payload in sorted_rows:
                f.write(f"{key}\t{payload}\n".encode("utf-8"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, output_path)
        _fsync_dir(os.path.dirname(os.path.abspath(output_path)))

    # -- merge phase ---------------------------------------------------------
    def _merge_phase(self, output_path: str) -> None:
        self.pool.set_workers(self._initial_workers)
        while True:
            if self._cancel.is_set():
                self.manifest.log_event("cancel", {"phase": "merging"})
                raise SortCancelled("operator cancelled; unmerged runs persist "
                                    "in the manifest and can be reattached")
            # completions first: a just-committed task must not count as
            # inflight when the scheduler decides whether the next merge is
            # the final one (otherwise a spurious 1-run "final" merge can be
            # emitted, re-reading the whole data set)
            self._drain_done()
            live = self.manifest.live_runs()
            if not live and self.inflight_count() == 0:
                break
            self._try_submit(output_path)
            self._wait_done()
        self._drain_done()  # deliver commit hooks for the last task(s)
        self.manifest.set_phase("done")
        self.manifest.log_event("done", {"output": output_path})
        shutil.rmtree(self.runs_dir, ignore_errors=True)

    def _handle_done(self, item) -> None:
        task_id, record, err = item
        with self._inflight_lock:
            self._inflight.pop(task_id, None)
        if err is not None:
            if isinstance(err, SortCancelled):
                self.manifest.log_event("cancel", {"phase": "merging"})
            raise err
        self._hook("on_commit", record)

    def _drain_done(self) -> None:
        while True:
            try:
                item = self.done_q.get_nowait()
            except queue.Empty:
                return
            self._handle_done(item)

    def _wait_done(self) -> None:
        try:
            item = self.done_q.get(timeout=0.05)
        except queue.Empty:
            return
        self._handle_done(item)

    def _try_submit(self, output_path: str) -> None:
        while True:
            # consistent snapshot: a worker removes its task from _inflight
            # atomically with the manifest commit (same lock), so here a task
            # is inflight iff its output runs are not yet in the manifest
            with self._inflight_lock:
                live = self.manifest.live_runs()
                inflight = dict(self._inflight)
            # admission control: never queue more merge tasks than there are
            # workers to run them; keeps "inflight" truthful and lets the
            # scheduler re-evaluate the tree after every commit
            if len(inflight) >= max(1, self.pool.count()):
                return
            busy = set()
            for t in inflight.values():
                busy.update(t["inputs"])
            available = [r for r in live if r["id"] not in busy]
            if not available:
                return
            is_final = (not inflight and len(available) == len(live)
                        and len(available) <= self.fan_in)
            if len(available) < 2 and not is_final:
                return
            if not is_final and inflight and len(available) < self.fan_in:
                # look-ahead: merging a partial group now would force small
                # "filler" merges at the top of the tree (the most expensive
                # place); inflight merges are about to deliver better partners
                return
            max_bytes = None
            if not is_final and math.isfinite(self.quota.limit):
                max_bytes = self.quota.limit - self.quota.committed
            group = self._pick_group(available, is_final, max_bytes)
            if group is None:
                if inflight:
                    return  # a commit may enable the (quota-exempt) final merge
                smallest = sorted(r["bytes"] for r in available)
                pair = sum(smallest[:2]) if len(smallest) >= 2 else 0
                raise QuotaExceeded(
                    f"no merge group fits the disk quota headroom "
                    f"({max_bytes} bytes); smallest possible pair needs {pair}")
            if not is_final and max_bytes is not None:
                est = sum(r["bytes"] for r in group)
                if est > max_bytes:
                    if inflight:
                        return
                    raise QuotaExceeded(
                        f"static merge group of {est} bytes exceeds the disk "
                        f"quota headroom ({max_bytes} bytes)")
            task = self._new_task(group, is_final, output_path)
            with self._inflight_lock:
                self._inflight[task["id"]] = task
            self._hook("on_task_submit", task)
            self.pool.submit(task)
            self._hook("on_inflight", self.inflight_count())

    def _pick_group(self, available, is_final, max_bytes):
        if is_final:
            return sorted(available, key=lambda r: r["id"])
        if self.policy == "static":
            by_level: dict[int, list] = {}
            for r in available:
                by_level.setdefault(r["level"], []).append(r)
            for lvl in sorted(by_level):
                grp = sorted(by_level[lvl], key=lambda r: r["id"])
                if len(grp) >= 2:
                    return grp[: self.fan_in]
            s = sorted(available, key=lambda r: (r["level"], r["id"]))
            return s[: self.fan_in] if len(s) >= 2 else None
        # rebalanced: smallest-first (Huffman-style), shrink to fit quota
        s = sorted(available, key=lambda r: (r["bytes"], r["id"]))
        k = min(self.fan_in, len(s))
        if max_bytes is not None:
            while k >= 2 and sum(r["bytes"] for r in s[:k]) > max_bytes:
                k -= 1
            if k < 2:
                return None
        return s[:k] if k >= 2 else None

    def _new_task(self, group, is_final, output_path):
        tid = self.manifest.alloc_task_id()
        return {
            "id": tid,
            "inputs": [r["id"] for r in group],
            "input_bytes": sum(r["bytes"] for r in group),
            "level": max(r["level"] for r in group) + 1,
            "is_final": is_final,
            "out_run": None if is_final else self.manifest.alloc_run_id(),
            "output_path": output_path if is_final else None,
            "t_submit": time.time(),
        }

    # -- merge execution (worker threads) -------------------------------------
    def _exec_merge_guarded(self, task) -> None:
        try:
            self._exec_merge(task)
        except BaseException as e:  # reported to the scheduler via done_q
            self.done_q.put((task["id"], None, e))

    def _exec_merge(self, task) -> dict:
        t0 = time.time()
        self._hook("on_task_start", task)
        runs = {r["id"]: r for r in self.manifest.live_runs()}
        inputs = [runs[i] for i in task["inputs"] if i in runs]
        if len(inputs) != len(task["inputs"]):
            missing = [i for i in task["inputs"] if i not in runs]
            raise RecoveryError(f"merge task {task['id']}: input runs missing "
                                f"from manifest: {missing}")
        reservation = None
        if not task["is_final"]:
            # always reserve (a no-op wait when the limit is infinite) so the
            # quota's peak tracker sees the true transient disk footprint
            reservation = self.quota.reserve(task["input_bytes"], self._cancel)
        readers = [_RunReader(self.runs_dir / r["path"]) for r in inputs]
        heap = []
        for idx, rd in enumerate(readers):
            first = rd.next()
            if first is not None:
                key, seq, payload = first
                heapq.heappush(heap, (key, seq, idx, payload))
        if task["is_final"]:
            out_final = Path(task["output_path"])
            out_tmp = Path(str(out_final) + ".tmp")
        else:
            out_final = self.runs_dir / f"run-{task['out_run']:05d}.run"
            out_tmp = self.runs_dir / (out_final.name + ".tmp")
        rows = 0
        written = 0
        try:
            with open(out_tmp, "wb") as out:
                while heap:
                    if rows % self.row_check == 0:
                        if self._cancel.is_set():
                            raise SortCancelled(
                                f"merge task {task['id']} aborted at row {rows}")
                        self._hook("on_rows", task["id"], rows)
                    key, seq, idx, payload = heapq.heappop(heap)
                    if task["is_final"]:
                        b = f"{key}\t{payload}\n".encode("utf-8")
                    else:
                        b = f"{esc(key)}\t{seq}\t{esc(payload)}\n".encode("utf-8")
                    out.write(b)
                    written += len(b)
                    rows += 1
                    nxt = readers[idx].next()
                    if nxt is not None:
                        k2, s2, p2 = nxt
                        heapq.heappush(heap, (k2, s2, idx, p2))
                out.flush()
                os.fsync(out.fileno())
            os.replace(out_tmp, out_final)
            _fsync_dir(out_final.parent)
        except BaseException:
            # crash-like abort: the partial *.tmp is left behind on purpose;
            # recovery deletes any file the manifest does not reference.
            for rd in readers:
                rd.close()
            if reservation is not None:
                self.quota.abort_reservation(reservation)
            raise
        for rd in readers:
            rd.close()
        bytes_read = sum(rd.bytes_read for rd in readers)
        record = {
            "task": task["id"],
            "inputs": task["inputs"],
            "output": "FINAL" if task["is_final"] else task["out_run"],
            "level": task["level"],
            "rows": rows,
            "bytes_read": bytes_read,
            "bytes_written": written,
            "ms": round((time.time() - t0) * 1000, 1),
            "worker": threading.current_thread().name,
            "t0": round(t0, 3),
            "t1": round(time.time(), 3),
        }
        # commit + inflight-pop + done-signal are one critical section: the
        # scheduler may conclude "all work is done" only after the record is
        # already queued for delivery (hooks/stats never miss the last merge)
        if task["is_final"]:
            with self._inflight_lock:
                self.manifest.commit_final(task, record)
                self._inflight.pop(task["id"], None)
                self.done_q.put((task["id"], record, None))
            self.quota.drop_committed(task["input_bytes"])
        else:
            new_run = {"id": task["out_run"], "path": out_final.name,
                       "rows": rows, "bytes": written, "level": task["level"]}
            with self._inflight_lock:
                self.manifest.commit_merge(task, record, new_run)
                self._inflight.pop(task["id"], None)
                self.done_q.put((task["id"], record, None))
            if reservation is not None:
                self.quota.commit_reservation(reservation, written,
                                              task["input_bytes"])
        for r in inputs:  # inputs are consumed only after the commit
            try:
                (self.runs_dir / r["path"]).unlink()
            except OSError:
                pass
        return record

    # -- reporting -------------------------------------------------------------
    def report(self) -> dict:
        d = self.manifest.data
        spills = d["spill_log"]
        merges = d["merge_log"]
        spill_bytes = sum(s["bytes"] for s in spills)
        total_read = sum(m["bytes_read"] for m in merges)
        total_written = sum(m["bytes_written"] for m in merges)
        levels: dict[int, dict] = {}
        for m in merges:
            lv = levels.setdefault(m["level"], {"tasks": 0, "bytes_read": 0,
                                                "bytes_written": 0,
                                                "t0": math.inf, "t1": 0.0})
            lv["tasks"] += 1
            lv["bytes_read"] += m["bytes_read"]
            lv["bytes_written"] += m["bytes_written"]
            lv["t0"] = min(lv["t0"], m["t0"])
            lv["t1"] = max(lv["t1"], m["t1"])
        for lv in levels.values():
            lv["wall_ms"] = round((lv["t1"] - lv["t0"]) * 1000, 1) \
                if lv["tasks"] else 0.0
            del lv["t0"]
            del lv["t1"]
        slowest_wall = max(levels, key=lambda l: levels[l]["wall_ms"],
                           default=None)
        slowest_bytes = max(levels, key=lambda l: levels[l]["bytes_read"],
                            default=None)
        return {
            "phase": d["phase"],
            "runs_spilled": len(spills),
            "spill_bytes": spill_bytes,
            "run_sizes": [s["bytes"] for s in spills],
            "merges": len(merges),
            "total_read": total_read,
            "total_written": total_written,
            # bytes read by merges beyond one full pass over the spilled data
            "repeated_reads": max(0, total_read - spill_bytes),
            "read_amplification": (total_read / spill_bytes) if spill_bytes else 1.0,
            "levels": {str(k): v for k, v in sorted(levels.items())},
            "slowest_stage_wall": slowest_wall,
            "slowest_stage_bytes": slowest_bytes,
            "peak_disk": self.quota.peak,
            "quota": self.quota.limit if math.isfinite(self.quota.limit) else None,
            "events": d["events"],
        }

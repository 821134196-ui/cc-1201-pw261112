# extsort — elastic, recoverable external sort operator

An external merge-sort operator (Python 3, stdlib only) built around four
requirements:

1. **Elastic workers** — merge worker threads can be added and removed at
   runtime; shrinking is graceful (a worker retires after its current task,
   in-flight tasks are never lost).
2. **Crash recovery** — once runs are spilled, the manager thread may exit at
   any time (including mid-merge, with parallel merges in flight); a new
   manager reattaches to the unmerged runs and finishes the sort.
3. **Stable sort** — equal keys always keep their original input order.
4. **Disk-quota aware** — the operator never exceeds a configurable spill
   quota; tight quotas throttle merge parallelism instead of failing, and an
   impossible quota raises `QuotaExceeded` instead of deadlocking.

It records segmentation (runs and their sizes) and read volumes (per merge
stage), and can compare a **static merge tree** against a **load-rebalanced**
one on slowest stage and repeated reads.

## Layout

```
extsort/operator.py   core: ExternalSortOperator, Manifest, DiskQuota, WorkerPool
extsort/verify.py     sortedness / stability / exact-match verification
demo.py               scenarios S1-S4 (see below)
test_extsort.py       13 correctness tests
```

Run:

```
python3 -m unittest test_extsort -v
python3 demo.py
```

## How it works

### Stability

Every input row gets a global monotonic `seq` at spill time. Runs store
`esc(key) TAB seq TAB esc(payload)`; in-memory sorts and k-way merges order by
`(key, seq)`. Because `seq` is unique and follows input order, equal keys keep
their original order across arbitrarily re-grouped merges and crash recovery.

### Manifest and recovery

`<work_dir>/manifest.json` is the single source of truth: phase
(`spilling`/`merging`/`done`), live runs, and the full spill/merge logs (so
segmentation and read volumes survive a manager exit). It is updated
atomically (tmp + fsync + `os.replace`) under a lock.

A merge commits in this order:

1. write `run-NNNNN.run.tmp`, fsync, rename to `run-NNNNN.run`;
2. manifest commit (inputs removed, output added, merge logged) — atomic;
3. only then delete the input run files.

A crash anywhere leaves a consistent state. On attach, the operator:

* validates the input fingerprint (size + CRC32) against the manifest;
* deletes every file in `runs/` the manifest does not reference (orphan
  `*.tmp` from aborted merges, stale outputs, consumed inputs);
* adopts the still-unmerged runs and resumes merge scheduling;
* if the crash happened mid-spill, discards the partial runs and respills
  (logged as `spill_reset`).

Cancellation is crash-like on purpose: aborted merges leave their `*.tmp`
behind so recovery's orphan cleanup is exercised. Two parallel merges can be
in flight across the cancellation boundary; both are redone after reattach
(verified in `test_two_parallel_merges_cross_cancel_boundary`).

The scheduler removes a committed task from its in-flight set **atomically
with the manifest commit** (same lock). Without that, a just-committed task
can still look in-flight while its output run is already visible, which once
produced a spurious 1-run "final" merge re-reading the whole data set.

### Elastic workers

`WorkerPool.set_workers(n)` may be called at any time, from any thread.
Growing spawns workers immediately; shrinking only raises a retire flag —
workers exit after their current task. `set_workers(0)` pauses merging
entirely; scaling back up resumes it. The scheduler admits at most
`max(1, workers)` in-flight tasks, so "in-flight" always means "actually
running", and the merge tree is re-evaluated after every commit.

### Disk quota

`DiskQuota` accounts `committed` bytes (runs referenced by the manifest) +
`reserved` bytes (outputs of merges in flight). A merge starts only when
`committed + reserved + estimate <= limit`; otherwise its worker waits on a
condition (woken by commits or cancellation). The **final merge is exempt** —
its output goes to the result path, not the spill area. If no merge group can
ever fit the headroom and nothing is in flight, the scheduler raises
`QuotaExceeded` rather than deadlocking. Peak usage is tracked and reported.

### Merge policies

* `static` — the classic fixed tree: group runs of the lowest level in run-id
  order with a fixed fan-in; run sizes are ignored.
* `rebalanced` — load-aware: always merge the *fan-in smallest* available
  runs (Huffman-style greedy), shrinking the fan-in when quota headroom
  requires. Two scheduler rules make it work online:
  * *admission control* — groups are formed per free worker slot and
    re-decided after every commit, so the tree is genuinely rebalanced by
    the sizes that merges actually produce;
  * *look-ahead* — while merges are in flight, a partial group
    (`available < fan_in`) is not started: waiting for the in-flight results
    avoids small "filler" merges at the top of the tree, the most expensive
    place (a 2-way filler merge near the root re-reads gigabytes).

### Metrics

`report()` (persisted in the manifest, so it survives recovery):

* `runs_spilled`, `run_sizes`, `spill_bytes` — segmentation;
* `levels` — per-stage merges / bytes read / wall time; `slowest_stage_*`;
* `total_read`, `repeated_reads` (= merge reads beyond one full pass over the
  spilled data), `read_amplification`;
* `peak_disk` vs `quota`;
* `events` — worker scaling, cancel, recover, done.

## Demo scenarios (`demo.py`)

Input: 200k rows, 500 distinct keys (heavy duplication), ~7.6 MiB.

* **S1** — elastic workers: 1 → 4 → 0 (full pause) → 3 during the merge phase.
* **S2** — cancellation boundary: 2 parallel merges in flight when the manager
  thread exits; a new manager reattaches under a 1.8x quota, cleans the
  orphans, re-merges the aborted runs, finishes. Output verified stable.
* **S3** — tight disk: quota tightened to 1.35x spilled bytes right after the
  spill phase; parallelism is throttled, peak stays under the quota.
* **S4** — static vs rebalanced tree on 28 skewed runs (128 KiB – 1 MiB, from
  a varying spill budget that simulates memory pressure).

Measured on this machine (WSL2, 9p mount):

```
policy         merges total read  repeated rd   heaviest interm.  peak disk
static              9   22.84 MiB    13.98 MiB     L1    8.86 MiB  17.11 MiB
rebalanced          9   20.08 MiB    11.22 MiB     L2    7.86 MiB  16.72 MiB

per-stage read volumes:
  level 1: static=  8.86 MiB   rebalanced=  3.36 MiB
  level 2: static=  5.13 MiB   rebalanced=  7.86 MiB
  level 3: static=  8.86 MiB   rebalanced=  8.86 MiB   (final merge, full pass)

rebalancing saves 2.77 MiB of repeated reads (19.8% of static's)
```

The static tree reads the entire data set already at level 1 (it merges big
runs as eagerly as small ones); the rebalanced tree keeps big runs at the
leaves and cuts repeated reads by ~20%. The final level is a full pass for
both — unavoidable, it produces the output.

## Environment note

The workspace here is a 9p/drvfs mount where a just-renamed file can be
momentarily invisible to `stat` while still showing in directory listings
(observed: `listdir` shows `manifest.json`, `stat` says ENOENT). The operator
itself is unaffected (it never stats the manifest after writing it), but
`shutil.copytree` of a work dir raced with it — `ExternalSortOperator.clone_to`
copies the manifest from the authoritative in-memory copy and retries run-file
copies, which is robust against this.

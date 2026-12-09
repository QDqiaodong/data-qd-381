# Recoverable paired capacity allocation

A laboratory allocation needs units from the bench and archival-capacity pools. Each pool has its own SQLite WAL database, and a coordinator uses a separate WAL database for the authoritative commit or abort decision. `Coordinator.reserve(id, plan)` prepares both sides before recording a durable commit. A known capacity rejection records an abort and releases preparations. A matching retry or `recover()` settles incomplete outcomes. A transaction with no recorded decision is aborted on recovery. Prepared and committed units both count against admission. Identifiers retain their outcomes and cannot be reused with a different plan.

The participants may briefly show different local progress after a durable decision. Consumers should use the coordinator outcome as authoritative. Run one coordinator database per fixed pair of pool databases on a local POSIX filesystem. The coordinator serializes operations with an OS file lock. This baseline does not reclaim unbounded transaction history or undo a completed allocation. It demonstrates process interruption rather than media failure.

Run `python3 -B -m unittest -v` and `python3 -B demo.py` with Python 3.11 and its standard SQLite library. The synthetic demo kills a real process after it records a commit, observes 2 and 3 prepared units, reopens the databases and applies both commits. A subsequent capacity rejection releases its partial preparation.

## Cancelling a completed allocation and handing the benches over

After an experiment is cancelled, `Coordinator.cancel(identity)` revokes a **fully committed** two-pool allocation. It returns a stable, non-empty voucher string (the handover slip); repeating `cancel` for the same identity returns the identical voucher. Cancel rejects (`AllocationError`) an unknown identity, an originally rejected allocation, a still-pending preparation, or a committed decision whose pool commits were not all completed (`done=0`). The original `reserve` replay still reports the historical `committed`, and reusing the identity with a different plan is still rejected.

The revocation has two different effects:

- the `storage` (archival) batch is returned to ordinary capacity by the coordinator's `recover()` (a `cancellation` row records the pending, targeted release; repeated recovery never releases a later allocation);
- the whole `bench` batch stays occupied and is bound to the voucher, so the duty officer can hand it to a successor experiment.

`cancel` only writes the coordinator database and the bench database. As long as those two are writable it returns the voucher well under one second even if `storage` is permanently unwritable; the archival return is completed later by `Coordinator.recover()` once storage is available again.

The duty officer runs `Pool(bench_path).start_bench(new_identity, voucher)`, which returns `'started'` and atomically transfers the entire cancelled bench batch to the new experiment. The voucher ledger lives in the bench SQLite file itself, so a reopened bench handles the handoff with the coordinator and storage databases unavailable. Forged or altered slips, slips whose cancellation is not confirmed, and slips already consumed by another experiment raise `AllocationError` without changing occupancy. Replaying the same experiment with the same slip after a restart returns `'started'`; the same identity with a different voucher, or an identity already registered as an ordinary pool allocation, is rejected. Two different experiments contending for one voucher have exactly one winner (SQLite's write lock plus a conditional claim). An unused voucher keeps its bench units counted in `Pool.held()`; ordinary `reserve` cannot take them.

An identity that has been released through `start_bench` can never call `Coordinator.reserve` again — it raises `AllocationError` even for the same bench quantity, and no decision row or occupancy change is written. All cancellations and handoffs are durable across process exit and reopen.

`python3 -B acceptance.py` runs the full acceptance scenario (two capacity-5 pools, `bench=4, storage=3`, permission fault injection under `/tmp`, a killed coordinator subprocess, bench-only tamper/contention/replay workers, recovery of the storage return, the rejected winner reserve, and the newcomer allocation). `test_handoff.py` covers the same contract as unit tests, including the pre-decision and post-decision interruption fixtures.

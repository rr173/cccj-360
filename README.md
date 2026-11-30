# Multi-tenant notes with online restore

A multi-tenant note service (FastAPI + SQLite + local file snapshots) that can
restore a tenant's notes from a snapshot **into a new workspace while the live
workspace keeps serving**, then switch over only when an admin confirms.

Everything is local: the routing/control state lives in one SQLite file, each
workspace generation is its own SQLite file, and snapshots are directories of
files with a manifest. No cloud database, no in-memory-only routing.

## Quick start

```bash
python3 -m pip install --user --break-system-packages fastapi uvicorn httpx pytest

# run the service (debug mode enables pause points)
python3 -m notes_service --port 8000 --data-dir ./data --debug

# or with several workers (routing is read from SQLite on every request)
python3 -m notes_service --port 8000 --data-dir ./data --debug --workers 3

# run the tests (start real server subprocesses)
python3 -m pytest tests/ -q

# run the real-files demo of the four scenarios
python3 demo/run_demo.py
```

## Layout on disk

```
data/
  state.db                     control DB: tenants, workspaces, snapshots,
                               restores, request_log, pause_points, boots
  tenants/<tenant>/
    ws-1.db                    workspace generation 1 (a complete notes DB)
    ws-2.db                    workspace generation 2 (e.g. a restored one)
    .building-ws-N.db          transient build artifact (never referenced)
  snapshots/<snapshot_id>/
    manifest.json              tenant, source gen, per-note length+sha256,
                               and the hash of the canonical manifest body
    notes/<file>.json          one file per note
```

`tenants.current_gen` in `state.db` is the single source of truth for routing.
There is no per-tenant routing cache in process memory; every request is
*admitted* by reading `current_gen` from SQLite in a transaction.

## Request lifecycle (admission / commit)

1. **Admission.** For each HTTP request the service opens a control-DB write
   transaction, reads `tenants.current_gen`, and inserts a `request_log` row
   that records the admitted generation. Retrying the same `x-request-id`
   returns the recorded outcome instead of re-routing (so a retried write keeps
   its original generation and cannot sneak into a newer workspace).
2. **Writes commit atomically with a generation fence.** The note mutation is
   applied in one SQLite transaction that ATTACHes the admitted workspace file
   and re-reads `tenants.current_gen`. If the tenant switched in the meantime,
   the whole transaction rolls back and the request is rejected with
   `409 workspace_changed`. Consequently a request can never be acknowledged
   and then dropped, and it can never land late in a newer workspace. (SQLite
   only guarantees this atomic multi-database commit when no attached DB uses
   WAL, so workspace files use rollback-journal mode.)
3. **Reads are fenced at output start.** A single-response read checks the
   generation and serves the note in one transaction; a streaming read
   (`?stream=1`) transitions to `streaming` atomically with a "still current?"
   check *before* the first byte. If the tenant switched before output began,
   the read fails with `409 workspace_changed` and never splices two
   generations into one response. A read that already began streaming keeps
   reading the snapshot it started on and runs to completion.

The switch's DB transaction and a write's commit transaction both take the
control-DB write lock, so exactly one of {write, switch} wins a race.

## Snapshots

`POST /v1/tenants/{t}/snapshots` reads all notes of the current generation
while holding the control-DB lock (so it is one coherent generation), writes a
manifest and per-note files under a `.building-` directory, fsyncs them, then
atomically renames the directory into place.

`GET`/`restore` verify a snapshot completely: the manifest body hash, every
file's length and sha256, the file set, and that the manifest's tenant matches
the requesting tenant. A corrupted or cross-tenant snapshot is rejected with
`422 snapshot_invalid` and can never be used as a restore candidate.

## Online restore

```
POST   /v1/tenants/{t}/restores                 {snapshot_id, restore_id?}
       -> verify snapshot + materialize candidate workspace (no switch)
          status: prepared.  The live workspace keeps serving/accepting edits.
GET    /v1/tenants/{t}/restores/{restore_id}
POST   /v1/tenants/{t}/restores/{restore_id}/switch
       -> atomically make the candidate current (admin confirmation).
          Re-sending returns the stored original result.
DELETE /v1/tenants/{t}/restores/{restore_id}
       -> discard a prepared-but-not-switched candidate.
```

- Preparation re-verifies the snapshot, reserves a fresh candidate generation,
  and builds `ws-<gen>.db` separately. It does **not** touch routing or the live
  workspace, so edits keep landing on the old generation.
- The candidate file is fsync'd and renamed into place **before** the switch
  transaction flips `current_gen`. After a crash the DB therefore points either
  fully at the old complete workspace or fully at the new complete workspace,
  never at a half-built directory.
- Pending edits made during preparation are **not merged**; after the switch
  they exist only in the now-`retired` old workspace, which `GET /v1/tenants/{t}`
  lists explicitly with `status: retired`.

## Reclamation

```
POST   /v1/tenants/{t}/workspaces/{gen}/reclaim
DELETE /v1/tenants/{t}/snapshots/{snapshot_id}
```

A retired (or discarded) workspace can be reclaimed only when no admitted read
response is still streaming from it. The status flip, the reader check, and the
file unlink happen under one DB lock; a reader that has not started output is
fenced out by its generation check, and a reader that has started is counted as
`streaming` until its response finishes. The current workspace cannot be
reclaimed; a candidate still owned by an in-flight restore cannot be reclaimed
(discard the restore first); a snapshot used by a preparing/prepared restore
cannot be reclaimed.

## Crash safety

- Publish order is *write temp file -> fsync -> rename -> fsync dir -> DB flip*,
  so `current_gen` never points at a missing or partial workspace file.
- On startup, leftover `.building-` artifacts are removed, and restores left
  `preparing` by a dead process are marked `interrupted` and cannot be switched.
  A `prepared` restore survives and can still be switched (its candidate was
  fully written before the row said `prepared`).
- Each web process heartbeats a `boots` row. On startup a process abandons
  in-flight requests / pause gates owned by a boot whose PID is gone (same
  host) or whose heartbeat is stale — but never those of a live sibling worker.
  This keeps "in-flight" bookkeeping correct with multiple workers.

## Pause points (debug)

Only mounted with `--debug`. Query `?pause=<point>` (or
`?pause=<op>:<point>` to scope it) makes the handling worker stop until the gate
is released via the debug endpoint. Gates live in SQLite, so any worker can
release any gate.

| point | where it pauses |
|---|---|
| `after_admission` | write/read admitted, before commit / before stream |
| `before_write_commit` | in the write path, just before the fenced commit |
| `read_before_stream` | streaming read admitted, before any byte |
| `read_mid_stream` | after the first chunk, mid-response |
| `prepare_after_verify` | snapshot verified, before candidate materializes |
| `materialize_before_rename` | candidate temp file written, before rename |
| `prepare_before_publish` | candidate file placed, before restore marked prepared |
| `switch_before_commit` | inside switch, before the DB commit |
| `switch_after_commit` | switch committed, before the response returns |

```
GET  /debug/pauses                       list waiting gates (+ token)
POST /debug/pauses/release  {token}      release one
POST /debug/pauses/release  {point}      release all at a point
```

## Notes API

```
POST /v1/tenants/{t}/notes                 {note_id?, title?, body?}
PUT  /v1/tenants/{t}/notes/{note_id}       {version, title?, body?}   (optimistic)
GET  /v1/tenants/{t}/notes/{note_id}       [?stream=1&stream_delay=..]
GET  /v1/tenants/{t}/notes                 list
GET  /v1/tenants/{t}                       tenant status + workspaces
```

Successful responses carry `x-workspace-gen` and `x-request-id`. Write
conflicts return `409 version_conflict` with `current_version`.

## Test map

- `tests/test_basic.py` — CRUD, optimistic versions, tenant isolation, replay.
- `tests/test_restore_semantics.py` — edit-during-prepare, switch visibility,
  stale write rejected, committed old write retained in retired workspace,
  streaming old read finishes then reclaim works, unstarted old read rejected.
- `tests/test_integrity.py` — manifest/length/hash/tamper/cross-tenant checks,
  discard, candidate/snapshot/current reclamation rules.
- `tests/test_crash_restart.py` — kill before/after switch commit, kill during
  file landing, kill during prepare; restart serves exactly one complete
  workspace; stale streaming reader abandoned after crash.
- `tests/test_concurrency.py` — switch visible across 3 uvicorn workers; a
  write-vs-switch storm never loses or misroutes an acknowledged write.
- `demo/run_demo.py` — real-files walkthrough of the four scenarios, printing
  the actual workspace files and DB rows at each step.

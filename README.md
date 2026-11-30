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

# configure the per-tenant attachment quota and credential lifetime
python3 -m notes_service --port 8000 --data-dir ./data \
    --tenant-quota-bytes 104857600 --upload-ttl-seconds 900

# or with several workers (routing is read from SQLite on every request)
python3 -m notes_service --port 8000 --data-dir ./data --debug --workers 3

# run the tests (start real server subprocesses)
python3 -m pytest tests/ -q

# run the real-files demo of the four restore scenarios
python3 demo/run_demo.py

# run the real-files demo of uploads, quota races and snapshot retention
python3 demo/run_attachment_demo.py
```

## Layout on disk

```
data/
  state.db                     control DB: tenants, workspaces, snapshots,
                               restores, request_log, pause_points, boots,
                               uploads, blobs, note/snapshot attachments,
                               download pins, tenant_limits
  tenants/<tenant>/
    ws-1.db                    workspace generation 1 (a complete notes DB)
    ws-2.db                    workspace generation 2 (e.g. a restored one)
    .building-ws-N.db          transient build artifact (never referenced)
  snapshots/<snapshot_id>/
    manifest.json              tenant, source gen, per-note length+sha256,
                               attachment associations, and the hash of the
                               canonical manifest body
    notes/<file>.json          one file per note
  attachments/<tenant>/
    <shard>/<sha256>           verified content-addressed blob (one per digest)
    tmp/.upload-<id>.<attempt>.part
                               streamed bytes of an in-flight upload attempt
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
| `attachment_download_start` | blob pinned for a download, before any byte |

```
GET  /debug/pauses                       list waiting gates (+ token)
POST /debug/pauses/release  {token}      release one
POST /debug/pauses/release  {point}      release all at a point
```

## Notes API

```
POST /v1/tenants/{t}/notes                 {note_id?, title?, body?, attachments?}
PUT  /v1/tenants/{t}/notes/{note_id}       {version, title?, body?, attachments?}   (optimistic)
GET  /v1/tenants/{t}/notes/{note_id}       [?stream=1&stream_delay=..]
GET  /v1/tenants/{t}/notes                 list
GET  /v1/tenants/{t}                       tenant status + workspaces + quota
```

Successful responses carry `x-workspace-gen` and `x-request-id`. Write
conflicts return `409 version_conflict` with `current_version`.

## Attachments and per-tenant quota

Blobs are **content-addressed**: a verified `(tenant, sha256)` is stored once
on disk and counted once against the tenant quota no matter how many uploads,
notes or snapshots reference it. Everything is tenant-scoped — credentials,
blobs, associations and downloads never cross tenants.

### Upload flow (declare → reserve → stream → verify)

```
POST /v1/tenants/{t}/uploads
     {upload_id, size_bytes, sha256}
   -> 201 credential {upload_id, status:"open", expires_at, expires_in, upload_url}
      quota is reserved BEFORE any byte is accepted.
PUT  /v1/tenants/{t}/uploads/{upload_id}/content     (raw bytes, streamed)
   -> 200 {status:"completed"} after length + sha256 verification; a mismatch
      returns 422 verification_failed, publishes nothing, and leaves the
      still-valid credential open for retry.
GET  /v1/tenants/{t}/uploads/{upload_id}             credential state
POST /v1/tenants/{t}/uploads/{upload_id}/cancel      release the reservation
```

Declaration rules, all enforced under one serialized SQLite write transaction:

* re-sending the **same upload id with the same declaration** returns the
  original credential and state; any different declaration for that id is
  rejected (`409 upload_declaration_conflict`);
* while a digest occupies quota, the **same sha256 with a different length is
  rejected** (`409 digest_length_conflict`) for every upload id;
* identical content from concurrent uploads reserves/counts **once**, including
  uploads that are still open;
* quota exhaustion returns `413 quota_exceeded` with `quota_bytes`,
  `used_bytes`, `available_bytes` and `requested_bytes`;
* cancelled or expired credentials can neither complete nor gain new
  references, and immediately release what they reserved.

The `PUT content` handler streams chunks to a per-attempt temp file (small
bodies may stay in memory; large ones spool to disk), so a slow or stalled
client never blocks other note requests.

### Associating, reading and downloading

`attachments` on create/update is an array of
`{upload_id, attachment_id?, filename?, media_type?}`. Only **completed,
unexpired** credentials of the same tenant may be referenced. On update:

* field omitted → the existing attachment list is kept;
* explicit array (including `[]`) → the whole list is replaced;
* the existing optimistic `version` check is unchanged.

Reads return each attachment's `attachment_id`, `sha256`, `size_bytes` and
display metadata. Downloads must traverse a **current note association**:

```
GET /v1/tenants/{t}/notes/{note_id}/attachments/{attachment_id}/download
```

The association lookup, blob check and a download pin commit in one
transaction before the first byte, so concurrent reclamation cannot unlink the
file mid-download. Removing the live association makes the download return
`404 attachment_not_found` even when the blob is still retained elsewhere.

### Quota and retention

```
GET /v1/tenants/{t}/quota     -> {quota_bytes, used_bytes, available_bytes, ...}
PUT  /v1/tenants/{t}/quota     {quota_bytes}                  runtime override
POST /v1/tenants/{t}/reclaim-attachments                      force orphan sweep
```

The default per-tenant limit is configured at deployment with
`NOTES_TENANT_QUOTA_BYTES` (or `--tenant-quota-bytes`); per-tenant seeds may
also be placed in `<data-dir>/tenant_quotas.json`, and `PUT /quota` overrides
them at runtime. A distinct blob is billable while **any** of these holds:

1. an unexpired `open`/`completed` upload credential for its digest;
2. a `note_attachments` row of a workspace generation not yet reclaimed;
3. a `snapshot_attachments` row of a retained snapshot;
4. an in-flight download that started but has not finished.

Snapshots fix the attachment associations at creation: the rows are written in
the same locked transaction that reads the generation, and the manifest carries
an `attachments` section. Removing an attachment from the live note therefore
never breaks a download from an older snapshot; after a restore the note serves
the original blob through the snapshot's associations. Snapshots written before
attachments existed have no `attachments` section and still restore cleanly.

When the last retention source disappears the blob is reclaimed (on quota
read, credential expiry/cancel, workspace/snapshot reclamation, or the explicit
sweep endpoint), and its bytes become available again. An actively downloading
or re-reserved blob is never deleted. On restart, partial `.part` upload files
are swept (the client re-sends within the credential TTL), completed blobs stay
downloadable, stale download pins are released, and garbage blob files with no
database row are removed.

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
- `tests/test_attachments.py` — quota reservation before bytes; declaration /
  digest-length / idempotency conflicts; identical content counted once;
  verification failure retry; cancel and expiry terminality; note keep/replace/
  omit semantics; download-through-live-association and download pinning;
  **snapshot retention holding quota and surviving attachment removal**;
  **parallel quota grabbing that never exceeds the limit**; slow upload not
  blocking note traffic; **interrupted upload retry and crash/restart
  durability**; tenant isolation; quota override and seed file.
- `demo/run_demo.py` — real-files walkthrough of the four scenarios, printing
  the actual workspace files and DB rows at each step.

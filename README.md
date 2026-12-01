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

# configure how many change-log rows each active workspace keeps and the
# maximum page size of the offline-sync changes feed
python3 -m notes_service --port 8000 --data-dir ./data \
    --sync-change-retention 5000 --sync-page-limit 200

# or with several workers (routing is read from SQLite on every request)
python3 -m notes_service --port 8000 --data-dir ./data --debug --workers 3

# run the tests (start real server subprocesses)
python3 -m pytest tests/ -q

# run the real-files demo of the four restore scenarios
python3 demo/run_demo.py

# run the real-files demo of uploads, quota races and snapshot retention
python3 demo/run_attachment_demo.py

# run the real-files demo of the offline sync / draft merge / resync flow
python3 demo/run_sync_demo.py

# run the real-files demo of owner/reader/editor sharing, cursors and restores
python3 demo/run_sharing_demo.py
```

## Identity and per-tenant owners

The service is designed to run behind a **trusted entry point** that
authenticates callers and forwards their identity in the `X-User-ID` header.
The header is treated as authoritative; there is no login implementation in
this service. Every tenant-scoped endpoint requires it:

* a missing or malformed `X-User-ID` is rejected with `401 identity_required`
  before any tenant resource is read;
* each tenant has exactly one **owner**, named by deployment configuration;
* a tenant with no configured owner serves nobody — every request to it fails
  with `403 tenant_owner_not_configured` (the workspace may be auto-provisioned
  but stays closed until an owner is configured).

Ownership is configured with a JSON file mapping tenant id to owner user id
(default `<data-dir>/tenant_owners.json`, override with
`NOTES_TENANT_OWNERS_FILE`). Both forms are accepted:

```json
{ "acme": "owner-1", "beta": "owner-2" }
```

```json
[ { "tenant": "acme", "owner": "owner-1" } ]
```

The mapping is re-applied on every startup and on every tenant touch, so
**existing and newly provisioned tenants follow the same rule** and ownership
can never be influenced by request data. Change the file and restart to
reconfigure an owner.

## Member sharing

The owner keeps every note private by default and can share individual notes
by note id. A grant carries one of two roles:

* **reader** — read the note, sync it, stream it, and download its currently
  associated attachments;
* **editor** — everything a reader can do, plus text edits through the
  ordinary update API and the offline-draft API.

Note creation, attachment uploads/association, quota, snapshots, restores,
workspace reclamation and tenant status remain **owner-only**. The same
visibility decision backs list, single read, streaming read and download, and
an unauthorized response never contains note content.

```
PUT    /v1/tenants/{t}/notes/{note_id}/members/{user_id}   {role: reader|editor}
       -> grant a role, change an existing role, or idempotently re-submit
          the same setting (status granted | role_changed | unchanged)
DELETE /v1/tenants/{t}/notes/{note_id}/members/{user_id}
       -> revoke (idempotent; status revoked | absent)
GET    /v1/tenants/{t}/notes/{note_id}/members             -> grants on one note
GET    /v1/tenants/{t}/members                              -> all grants in the tenant
```

### Grant epochs, cursors and credential claims

All sharing state is durable in the control DB. Every grant row has a
monotonically increasing `grant_epoch`, with a per-`(tenant, user)` high-water
mark (`grant_epochs`) that survives revocation:

* re-submitting an **identical** role changes nothing — no epoch bump, the
  member's cursor stays valid;
* a new grant, a role change or a revoke bumps the member's epoch and deletes
  their single `sync_cursors` row, so the next `sync/changes` call fails with
  `409 resync_required` and the device runs a full sync;
* a revoke followed immediately by re-granting the **same** role still starts a
  new epoch, so the old cursor can never survive the revoke;
* a grant change for one member never touches another member's cursor.

Cursor tokens bind `(tenant, user, generation, seq, grant_epoch)` and are only
honored for the tenant and user they were issued to. A member's full sync
delivers only their currently readable notes. Change pages are filtered to
current visibility while the watermark advances over the whole commit-ordered
log (including hidden rows), so a member **never skips a not-yet-delivered
visible change** and pages stay within the configured page limit.

Version credentials obtained through read/sync are claimed per member
(`credential_claims`) against the grant epoch in force. A member's first draft
requires a current **editor** role and a credential claimed during their
current continuous grant; any permission change breaks the equality and forces
a re-sync/re-claim. The owner's drafts remain identity-based. A processed draft
is idempotent: only the original submitter may re-send the same content, they
get back the original result — including after their grant has been revoked —
and a replay never performs another write.

### Concurrency, restart and restore semantics

* A text write and a revoke serialize on the control-DB write lock. The
  permission check is inside the write's fenced transaction, so a later write
  that has lost editor rights is rejected rather than applied.
* A read or download checks visibility in the transaction that starts the
  response/pin; a revocation landing first makes it fail. A streaming read that
  already produced its first chunk runs to completion.
* Grants, epochs, cursors and claims are rows in the control database and
  remain in force across process restarts.
* On an online workspace restore, existing grants keep applying **by note id**
  to the restored notes; grants are never restored from the snapshot. The old
  workspace's cursors and any unprocessed drafts stay invalid (a full sync and
  a fresh credential claim are required on the new generation), while already
  processed drafts still replay their stored outcome.

## Layout on disk

```
data/
  state.db                     control DB: tenants (incl. owner_id), workspaces,
                               snapshots, restores, request_log, pause_points,
                               boots, uploads, blobs, note/snapshot attachments,
                               download pins, tenant_limits, the offline sync
                               tables note_versions, note_changes,
                               draft_submissions, and the member-sharing tables
                               note_grants, grant_epochs, sync_cursors,
                               credential_claims
  tenant_owners.json           deployment config: {tenant: owner_user_id}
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

All endpoints require the gateway-verified `X-User-ID` header and are subject
to the owner/member visibility rules described under *Member sharing*.

```
POST /v1/tenants/{t}/notes                 {note_id?, title?, body?, attachments?}   (owner)
PUT  /v1/tenants/{t}/notes/{note_id}       {version, title?, body?, attachments?}   (owner/editor, optimistic)
GET  /v1/tenants/{t}/notes/{note_id}       [?stream=1&stream_delay=..]               (owner/reader of the note)
GET  /v1/tenants/{t}/notes                 list                                      (only visible notes)
PUT  /v1/tenants/{t}/notes/{note_id}/members/{user_id}  {role}                        (owner; sharing)
DELETE /v1/tenants/{t}/notes/{note_id}/members/{user_id}                              (owner; sharing)
GET  /v1/tenants/{t}/notes/{note_id}/members | GET /v1/tenants/{t}/members           (owner; sharing)
GET  /v1/tenants/{t}                       tenant status + workspaces + quota        (owner)
```

Successful write responses carry the new `version` together with its
`credential` (the opaque base token used by offline drafts; see *Offline
sync*). Successful responses carry `x-workspace-gen` and `x-request-id`. Write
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

## Offline sync

Devices can edit note titles/bodies while offline and reconcile later. The
ordinary note endpoints keep their existing optimistic `version` checks;
attachments stay on their existing upload/association endpoints and are not
part of offline drafts. Three endpoints back the feature:

```
GET  /v1/tenants/{t}/sync/full
       -> {workspace_gen, cursor, page_limit,
            notes: [{note_id, title, body, version, credential, ...}]}
GET  /v1/tenants/{t}/sync/changes?cursor=<token>[&limit=<n>]
       -> {workspace_gen, changes: [{note_id, title, body, version,
                                     credential, origin}],
            next_cursor, has_more}
POST /v1/tenants/{t}/sync/drafts
       {draft_id, note_id, base_version, credential, title?, body?}
       -> {status: applied|no_change|conflict, ...}
```

### Data model (all in the control DB, durable across restarts)

* **`note_versions`** — one row per text version ever issued for a note in a
  workspace generation, each with an opaque `credential`. A credential proves
  that an offline edit started from a real
  `(tenant, gen, note_id, version)` text. These rows are **never pruned**, so a
  credential stays verifiable even after its change record is gone, and after
  any restart. The ordinary create/update responses now also carry the new
  version's `credential`.
* **`note_changes`** — an append-only per-generation log. Every write that
  produced a text version appends one row with a monotonically increasing
  per-`(tenant, gen)` `seq`, the full post-write title/body, and
  `origin: "api"` or `"draft"`. Replaying the log therefore returns each
  write's content *as it was at that write*, even when the note is edited again
  afterwards. Only the most recent configured number of rows per **active
  workspace** is retained (`--sync-change-retention`, default 1000; env
  `NOTES_SYNC_CHANGE_RETENTION`).
* **`draft_submissions`** — the durable idempotency record keyed by
  `(tenant, draft_id)`, holding the first terminal outcome and a hash of the
  submitted content.

Cursors are opaque base64 tokens naming `(generation, seq)`. A page is served
by a primary-key range scan (`WHERE tenant=? AND gen=? AND seq>? ... LIMIT`),
so pulling a page never traverses the whole workspace, and `next_cursor` can
only move past rows that were actually delivered.

### Device workflow

1. **First sync / resync.** Call `GET .../sync/full`. Store every note
   together with its `version` and `credential` (the "base" for offline edits),
   and persist the returned `cursor`. The cursor's watermark corresponds
   exactly to the snapshot's content.
2. **Catch up.** Repeatedly call `GET .../sync/changes?cursor=<cursor>`,
   persisting each page's `next_cursor`, until `has_more` is false. Each change
   row is the full post-write note state; update local storage and adopt its
   `credential` as the new base for that version.
3. **Edit offline.** Edit the title/body of a previously read note locally,
   remembering the base `(note_id, base_version, credential)` you started from.
4. **Submit the draft.** On reconnect, `POST .../sync/drafts` with a
   client-generated `draft_id`, the base triple, and the changed field(s). The
   service three-way merges each field against **base / current / draft**:
   * field omitted from the draft → the current value is kept;
   * current still equals base → the draft value is applied;
   * current already equals the draft value → the field is treated as already
     merged (no change);
   * otherwise → a conflict. All conflicting fields and their current values
     are returned with `409 status:"conflict"`, and **the whole draft is
       rejected** (nothing is written).

   A draft that changes no text returns `200 status:"no_change"` and produces
   **no new version and no change row**; only a draft that actually changes text
   increments the version and appends an `origin:"draft"` change row (which is
   then pullable by every other device, exactly like an API write).
5. **Idempotent retries.** Re-sending the same `draft_id` with identical
   content returns the first stored outcome — applied, no-op, *or conflict* —
   even after a restart or a workspace switch. The same `draft_id` with
   different content is always rejected with `409 draft_id_conflict`.
   Invalid/unknown credentials fail with `409 invalid_credential`, and that
   rejection is itself stored and replayed for that draft id.

### Trimmed history and workspace restore

* If change rows before a cursor have been pruned (or the cursor names an older
  workspace generation after an admin-confirmed restore/switch), the changes
  endpoint answers `409 resync_required` (with `current_gen`). The device
  restarts from step 1 (`sync/full`).
* Version credentials are generation-scoped but never pruned: a credential from
  trimmed history still verifies for draft submission as long as the workspace
  generation it belongs to is still the current one.
* After a restore switches the tenant to a new generation, an **unprocessed**
  draft whose credential belongs to the old generation cannot write into the
  restored workspace — even when both generations contain the same note id and
  version numbers — it fails with `resync_required`/`invalid_credential`. An
  **already processed** draft still replays its original stored outcome without
  touching the new workspace.

### Durability and concurrency

The note write, its `note_versions` row, its `note_changes` row and the
`request_log` update commit in the existing single fenced SQLite transaction
(control DB + ATTACHed workspace DB, rollback-journal mode), so an
acknowledged write, a pullable change and a replayable draft outcome are always
the same set of facts before and after a crash, and concurrent writers
serialize on the write lock. Draft merging uses the same fence, so a draft
admitted on one generation is rejected rather than landing late in a newer one.

## Test map

- `tests/test_sharing.py` — identity/owner gating (missing header, unowned
  tenant, outsider), grant/role-change/revoke idempotency and epochs, identical
  visibility across list/single/stream/download, owner-only administration and
  writes, per-member full sync and commit-ordered paging without skipped
  changes, tenant/user-bound cursors, cursor invalidation on grant change and
  on revoke-plus-identical-regrant while other members continue, draft
  credential claims and re-claim after a permission change, submitter-only
  processed-draft replay (also after revoke), revoke-vs-write commit ordering,
  revoke-before-response-start vs an already-started stream, restart
  durability, and restore semantics (grants by note id, stale cursors/drafts).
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
- `tests/test_sync.py` — full-sync snapshot and matching cursor; change-log
  paging in commit order with post-write content preserved per row; clean
  three-way merges keeping unrelated online edits; conflicts listing fields and
  writing nothing; already-merged and no-op drafts producing no version; draft
  idempotency (replay of applied/no-op/conflict/validation results, same-id
  different-content rejection); tenant/workspace/note-scoped credentials;
  change-retention pruning forcing `resync_required` while credentials stay
  verifiable; resync and old-draft rejection after a restore switch; processed
  drafts replaying their original outcome post-switch; restart durability of
  cursors, credentials and drafts; concurrent mixed workloads and identical
  draft ids collapsing to one outcome; an in-flight draft fenced out by a
  switch.
- `demo/run_demo.py` — real-files walkthrough of the four scenarios, printing
  the actual workspace files and DB rows at each step.

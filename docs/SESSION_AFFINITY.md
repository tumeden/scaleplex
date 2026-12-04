# Playback-session worker affinity

Status: implemented in the orchestrator. On by default.
Turn it off with `SCALEPLEX_SESSION_AFFINITY=0`.

## Problem

When a user seeks, Plex stops the current transcoder and starts a new one.
The new job keeps the same **transcode-session UUID**, which appears in
`-progressurl …/transcode/session/<uuid>/<job-uuid>/progress`. Before this
change, the orchestrator scheduled every job independently (`dispatchTask` →
`pl.schedule()`). With more than one worker, a seek could therefore land on a
different worker.

Encoders on different workers don't produce interchangeable initialization.
Two hardware encoders producing H.264 Main at the same resolution can still
emit different parameter sets (PPS). When the initialization segment of one
worker's output is decoded together with media chunks from another worker's
output, the result is decode errors and block corruption. Each worker's own
init plus its own chunks decode cleanly. A client that keeps the first job's
initialization after a seek can therefore show corrupted video once the
playback moves to another worker.

The safe rule is to keep every job of one playback on a single worker. The
orchestrator assumes **nothing** about compatibility between workers: matching
codec, profile, resolution, vendor or GPU model does not mean the
initialization matches. It does **not** rewrite or splice headers.

## Identity

`affinityKey = sha256(serverScope)[:16] + ":" + transcodeSessionID`

* `transcodeSessionID` is the first path segment after
  `/transcode/session/` in `-progressurl`
  (`…/transcode/session/<id>/<job-id>/progress`). Plex fills it from the
  client's session parameter, so it is **not always a UUID**. Both UUIDs
  (lowercased) and other tokens such as `rm-15-1606-510193158` are accepted,
  as long as they consist of 1–128 characters from `[A-Za-z0-9._~-]` and
  start with a letter or digit. Anything else yields no identity. The
  per-spawn job id, the shim `session_id` (`<basename>-<pid>-<nonce>`) and
  the input filename are **not** used. The checkpoint cache still uses its
  own UUID-only parser.
* Affinity only helps if the client **reuses** this id for every job of one
  playback, including the jobs started by a seek. A client that sends a new
  id per job gets no protection: each job looks like a new playback and is
  scheduled freely, exactly as without affinity. Check this for each client
  type with the integration procedure below by comparing the `plex=` value
  in the log before and after a seek.
* `serverScope` keeps two Plex servers that share one orchestrator apart.
  It comes from the task envelope's `env`, in this order:
  1. `SCALEPLEX_PMS_INSTANCE_ID`: set by the shim from Preferences.xml
     `ProcessedMachineIdentifier` (or `MachineIdentifier`). An operator can
     override it.
  2. `SCALEPLEX_PMS_BASE_URL`: the worker-reachable PMS address. Older shims
     already send it.
  3. Empty: an unscoped key. This only matters if two servers produce the
     same session id, which is unlikely but possible for non-UUID ids.
* Jobs with no usable `-progressurl` session id get **no affinity** and keep the
  previous scheduling and recovery behavior exactly. This is a documented
  limitation: those jobs can still migrate on a seek.

## Placement rules

| Situation | Behaviour |
|---|---|
| New key | Normal scheduling (strategy, HW tiering, 503 fall-through). The worker that **accepts** becomes the pin. |
| Concurrent first requests for one key | The first request reserves the key. Others wait until it is assigned (up to `SCALEPLEX_AFFINITY_WAIT_SECONDS`) and then follow the pin. |
| Known key, pinned worker healthy | Dispatch **only** to the pinned worker. Different keys still spread across the fleet. |
| Pinned worker returns 503 (at capacity, e.g. the old job of the seek still holds the slot) | Retry the **same** worker until the wait deadline. Re-probe it each time. Never migrate. The worker's own `max_sessions` limit still applies, so capacity is never bypassed. |
| Still full after the wait | `503`. The pin is kept so a later retry can still land on the pinned worker. |
| Pinned worker unhealthy, draining or unreachable | Wait for it to come back healthy (same URL, re-probed). If it does not, return `409` and **tombstone** the key. |
| Pinned worker removed from the pool | Re-run discovery (DNS + probes) while waiting, in case the worker comes back (for example right after an orchestrator restart). If it does not, return `409` and tombstone the key. |
| Tombstoned key | `409` until `SCALEPLEX_AFFINITY_FAILED_TTL_SECONDS` has passed **after the playback's last job ended**. A tombstone never expires while any job of that playback is still running or being dispatched. The user needs to start playback again. |
| Affinity table full | `503` for the **new** playback (fail closed). Existing pins are never evicted to make room, and an identified playback never runs unprotected. Space returns as idle pins expire. |
| First job sent but the worker never answered (connection reset, timeout or EOF before headers) | The worker may already be encoding, so the job does **not** fall through to another worker. The playback is pinned to that worker and gets `502`, and Plex's retry follows the pin, or gets `409` if the worker is gone. Only a refused connection (dial failure) or a `503` falls through. |
| Another request tombstones the playback while a seek waits | The waiting seek stops with `409` before its next attempt. |
| Worker answers the job with an error (not `503`), e.g. `500` spawn failure | Nothing started, so this is **not** treated as accepted: no pin, no lease, no kill route. A new playback tries the next worker. A pinned seek gets the error relayed and keeps its pin. |
| Stream broke mid-job (worker died) | Mid-stream **recovery to another worker is disabled** for pinned sessions. The PMS-facing stream ends, and Plex's retry with the same UUID comes back through the pinned path: the same worker if it returns, otherwise `409`. |

The `409` body says what to do: `scaleplex: playback session is pinned to
an unavailable worker; restart playback`. The shim writes the body to stderr
(PMS log) and exits non-zero. The client gets a playback error, not corrupted
video.

## Lifetime and memory

* Each entry holds a reference count of jobs that are currently **running**.
  A job takes a lease when its worker accepts it and releases it when the job
  stream ends. Release is idempotent: a stale or late cleanup from an old seek
  job releases its own lease only once and never touches a newer entry.
* A job being dispatched to its pinned worker (including time spent waiting
  on capacity or health) holds a reservation on the entry. Until that
  dispatch ends, the entry can't expire.
* An entry with running jobs never expires, however long playback lasts.
  After the last job ends, the entry stays for
  `SCALEPLEX_AFFINITY_IDLE_TTL_SECONDS` (default 7200 s, 2 h). That covers
  the gap between a seek's kill and respawn, buffer stalls, Plex supervisor
  retries, and **long pauses**: Plex may stop the transcode while playback is
  paused, and resuming must still reach the same worker. An entry is about
  100 bytes, so the long window costs almost nothing.
* The table holds at most `SCALEPLEX_AFFINITY_MAX_ENTRIES` entries
  (default 4096). Expired entries are swept on insert and once a minute.
  When the table is full, new playbacks get `503`. Nothing is evicted, since
  evicting a pin would let that playback's next seek migrate. Small deployments
  never get near 4096 live playbacks.

## Orchestrator restart

The table is in memory. If `SCALEPLEX_AFFINITY_STATE_FILE` is set, every pin
change is written atomically (tmp + rename) as JSON with keys, worker URLs,
tombstones and timestamps, then fsynced and reloaded at startup. Entries
that were active get a fresh idle window, and their tombstones get a fresh
refusal window. Put the file on storage that survives a pod replacement: a
PVC or a hostPath, not an `emptyDir`.

If the state file exists but **can't be read or parsed**, the orchestrator
**refuses to start** (fail closed). That also covers a file with another
version, unknown fields, an invalid or **duplicate** entry, or **any data
after the JSON object**, so a partial or ambiguous load can't happen.
Starting empty would quietly drop every pin. To recover, fix the file or
delete it, accepting that playbacks running at that moment may move on their
next seek. Alternatively, unset `SCALEPLEX_AFFINITY_STATE_FILE`. A missing
file is fine: that is a first start.

A new pin is written to the state file **before** any of its job's output
reaches PMS. If that **write fails** (disk full, read-only volume), the job
is not served. The worker's stream is cancelled, PMS gets `503`, and the pin
stays in memory, pointing at that worker. A restart before the next
successful write therefore loses only a pin for which the client received
nothing. After the failure, further new playbacks get `503` until a write
succeeds. Follow-up jobs also require a successful write before their output
is served. The janitor retries every minute, and existing pins stay in memory.

**Without a state file** (the default), a restart forgets every pin. A seek
or Plex retry after the restart is then scheduled as a new key and **can move
to a different worker**. That is the original failure mode. Operators who run
more than one worker should set the state file, or keep restarts of the
orchestrator out of playback hours.

## Logging

Logs show a short, non-secret form: `plex=<first 8 hex of uuid> srv=<first 8
hex of scope hash>`, plus worker URLs. Progress URLs, query strings and tokens
are never logged.

Example lines:

```
affinity: plex=1a2b3c4d srv=9f8e7d6c pinned to http://worker.example:3501
affinity: plex=1a2b3c4d srv=9f8e7d6c follow pin http://worker.example:3501 (job=movie-123-ab12cd34)
affinity: plex=1a2b3c4d srv=9f8e7d6c pinned worker http://worker.example:3501 at capacity, waiting
affinity: plex=1a2b3c4d srv=9f8e7d6c REJECT job movie-456-ef01ab23: pinned worker removed (http://worker.example:3501); restart playback
```

Metric: `scaleplex_orch_affinity_total{result=…}` with these results:
`new`, `follow`, `busy`, `reject_unavailable`, `reject_tombstone`, `pending_timeout`, `table_full`, `persist_refused`, `persist_failed`, `ambiguous_pinned`, `follow_failed`,
`no_key`, `recovery_blocked`.

## Configuration

| Env | Default | Meaning |
|---|---|---|
| `SCALEPLEX_SESSION_AFFINITY` | `1` | `0` turns affinity off (old behaviour; rollback switch). |
| `SCALEPLEX_AFFINITY_IDLE_TTL_SECONDS` | `7200` | How long a pin is kept after its last job ends. |
| `SCALEPLEX_AFFINITY_WAIT_SECONDS` | `15` | How long a pinned job waits for its worker (capacity or health). |
| `SCALEPLEX_AFFINITY_FAILED_TTL_SECONDS` | `120` | How long a tombstoned session is refused. |
| `SCALEPLEX_AFFINITY_MAX_ENTRIES` | `4096` | Table size bound. |
| `SCALEPLEX_AFFINITY_STATE_FILE` | unset | Optional persistence across orchestrator restarts. |
| `SCALEPLEX_PMS_INSTANCE_ID` (shim env) | Preferences.xml machine id | Server scope. |

## Limitations

* Affinity is the practical first fix, **not** seamless GPU failover. A real
  mid-playback worker change needs safe decoder reinitialization on the client
  or demonstrated bitstream compatibility. Until then, a pinned playback whose
  worker is lost gets a controlled failure.
* If a worker restarts at the **same URL** (for example a LIST worker), the
  orchestrator treats it as the same worker. That is correct when the same
  GPU and ffmpeg build come back. It is not verified if the hardware or image
  behind the URL changed.
* Jobs without a Plex progress URL get no affinity (see Identity).
* The checkpoint/resume cache (`checkpoint.go`) is still keyed by the bare
  Plex UUID. It is not server-scoped.
* The tombstone depends on the client starting a **new** transcode session
  UUID on a fresh playback. If a client reuses the UUID, it is refused until
  the failed TTL expires.

## Integration procedure (manual; not covered by automated tests)

Run this on a pool with at least two hardware workers, ideally with
different GPUs.

1. Deploy the orchestrator with affinity on. Optionally set
   `SCALEPLEX_LB_STRATEGY=round-robin` so different playbacks visibly spread.
2. On a Plex client, start playback of an H.264 transcode (force a quality
   that needs transcoding). Note the pinned worker in the orchestrator log
   (`affinity: … pinned to …`).
3. Seek forward and backward at least 20 times, mixing short (10 s) and long
   (10+ min) jumps, with a few seeks issued quickly one after another. Each
   seek must log `follow pin <same worker>`, and the picture must stay clean.
4. On a second device (or a second Plex server), start a different playback
   at the same time. It should land on another worker when the load or the
   strategy calls for it.
5. Capacity: set the pinned worker's `max_sessions` to 1 and seek. The
   orchestrator may log `at capacity, waiting` and then `follow pin`, and must
   **not** move the playback.
6. Failure: stop the pinned worker during playback. Expect a playback error
   (`REJECT … restart playback`) within about `SCALEPLEX_AFFINITY_WAIT_SECONDS`,
   **not** corrupted video. A fresh playback should then start on a surviving
   worker.
7. Restart the orchestrator during playback, with and without
   `SCALEPLEX_AFFINITY_STATE_FILE`, then seek. With the file the pin is kept.
   Without it, the playback may move (known limitation).
8. Optional bitstream check: save `init-stream0.m4s` and a few chunks before
   and after each seek, then decode `cat init chunks | ffmpeg -v error -i - -f null -`.
   There should be zero errors.

Record the results apart from the automated test results. Unit tests use
stub workers and do not decode any video.

## Deployment and rollback

* Deploy: build and roll out the orchestrator. Rolling out the shim is
  optional for affinity, since old shims are scoped by
  `SCALEPLEX_PMS_BASE_URL`.
* Output framing: the worker now prefixes **every line**. The old worker prefixed each pipe read, which dropped and misrouted lines. Bytes that do not end a line are sent as `[stdout-noeol]` or `[stderr-noeol]` frames.
  **Upgrade order: shim first, then workers.** A new shim reads both the old and the new worker output correctly. An old shim does not understand the `-noeol` frames and would write those bytes, with a stray newline, to stderr. To roll back, downgrade the workers before the shim.
* Rollback: set `SCALEPLEX_SESSION_AFFINITY=0` and restart the orchestrator,
  or redeploy the previous image. The shim change is additive (one extra env
  var) and safe to leave in place.

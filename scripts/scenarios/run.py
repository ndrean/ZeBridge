#!/usr/bin/env python3
"""The scenario battery — one command, one exit code.

    scripts/scenarios/run.py offline            # no stack needed
    scripts/scenarios/run.py live               # against the running native stack + bridge
    scripts/scenarios/run.py owns               # each starts its OWN bridge: stop yours first
    scripts/scenarios/run.py all                # offline, then live, then owns
    scripts/scenarios/run.py live -k mutate -k replies    # a subset by name
    scripts/scenarios/run.py --list

Groups, because the scenarios differ in what they need and what they break:

  offline   pure SQL / files / a scratch package — no bridge, no NATS, seconds each.
  live      need the long-running bridge (:27434) and act as a client principal
            (`NATS_CREDS`, default omar) or as the bridge (`bridge.creds`).
  owns      start a probe bridge (`--slot zb_probe --port 9096`) and refuse to run
            beside another — serialized here, never in a parallel lane.
  known_red regressions for a known, unfixed bug. Exit 1 means exactly that defect
            reproduced (expected); 0 the fix landed (move it to owns); 2 the harness
            could not set up; 3 another failure. Not part of `all`.
  manual    benchmarks and soaks that report rather than assert (speed, burst,
            leaksoak, objstore_race, bench_poll), and long checks to run by hand before a
            release (recreate_recovery): listed, never run by the battery.

Every scenario's exit code is its verdict (`zb.run`); this only sequences them, keeps
the per-scenario log, and fails if any failed. Env: `.env.bridge` sourced,
`BRIDGE_CDC_PUBLICATION`, `NATS_CREDS` for the client role (see below), `ZB_PSQL`
only when the database is not the native one.
"""
import argparse
import os
import pathlib
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PY = sys.executable
from zb import CREDS_DIR as CREDS   # the creds of the stack this runs on (zb.JWT_STATE)

# name → (role, note). role: "client" connects as NATS_CREDS's principal (omar unless
# set); "bridge" connects with bridge.creds; "none" needs no NATS at all.
GROUPS = {
    "offline": {
        "ingress_park_sql": ("none", "ordered-ingress SQL: durable parking, quota races, receipt/release atomicity and held-transaction contention (disposable PostgreSQL, no NATS)"),
        "render":        ("none",   "envsubst on both templates, applied to a scratch DB"),
        "tzguard":       ("none",   "naive timestamp columns refused at DDL time"),
        "tenant_writes": ("none",   "RLS + tenant stamping on the write path"),
        "guards":        ("none",   "version/delete write guards"),
        "generations":   ("none",   "zebridge_generations contract"),
        "unit_tests":    ("none",   "the harness's own unit tests (test_*.py): the known-defect exit codes, one client process per replica, the owns guard, the ingress trace, archive.py's wiring"),
        "envcheck":      ("none",   ".env.bridge vs .env.admin"),
        "abi":           ("none",   "libzb's exported functions and connect options against libzb/abi.json: a change must bump the version hosts check"),
        "enable_scoping": ("none",  "zebridge_enable's scoping choices: a read-only tenant table enables (§10fx), a dry run changes nothing, a nullable tenant column and an unscoped table are refused, writable and public still work"),
        "diagnose_databases": ("none", "bridge --diagnose on who may connect to its database: open beside unlocked others warns, open while others are locked and a connection that outlived a revoke are findings, lock_database.sql clears both (private stack)"),
        "grants_check":  ("none",   "the account's client grants against the bridge's: one grant short is exit 3 from --init-nats --check and a --diagnose finding; --update --store - (stdin) clears both and leaves the store file alone (scratch database, no NATS)"),
        "bridge_table_guard": ("none", "the database refuses a client write to a bridge-owned table: every zebridge_* table refuses INSERT, UPDATE, DELETE and TRUNCATE under a client principal, passes with none and as zb_sweeper, and leaves user tables and zebridge_private alone (scratch database, no bridge)"),
    },
    "live": {
        "check":         ("bridge", "declared vs actual drift"),
        "diagnose":      ("none",   "bridge --diagnose: the pre-run doctor says everything, changes nothing"),
        "revoke":        ("bridge", "deleting a principal's mapping purges its $KV.tenants key live"),
        "init_nats":     ("none",   "bridge --init-nats: the whole NATS stack generated, then BOOTED and proven"),
        "incarnation_migration": ("none", "disposable PostgreSQL: zebridge_incarnations fresh, upgraded from the catalogue's columns, re-applied, re-enabled without resetting identity; grants and publication wiring"),
        "leaf_tenants": ("none", "disposable PostgreSQL: leaf namespaces and explicit tenant lists, refused cross-scope invites, membership changes and policy escalation"),
        "leaf_trust": ("none", "disposable hub and supervised leaf: signed trust refresh, revocation, signing-key rotation, rollback rejection and stale-feed recovery"),
        "leaf_security": ("none",   "disposable Docker hub and leaf: link credentials cannot connect as clients or administer streams; loopback keeper cannot connect directly to the hub; local mirror creation, replication and deletion work"),
        "compose_crash": ("none", "the Compose stack's NATS and HAProxy start scripts, in Docker: back within 10 s of a SIGKILL, a renewed certificate served by the same process, a quick stop"),
        "hub_recovery": ("none", "disposable PostgreSQL and NATS: scoped native mutation, real checkpoint/pg_restore, returning replica reset and fresh-device seed"),
        "hub_fallback": ("none", "disposable hub/leaf: mirrored TS seeds; durable retry receipts; ordered enrolled TCP/WSS endpoints, initial and reconnect pool checks, both-down recovery without an explicit flush, identity/outbox persistence, TLS endpoint names, explicit overrides; build libzb endpoint-probe first"),
        "outbox_recovery": ("none", "disposable hub crash: real native/TS durable outboxes, 128 in-flight reservations, verdict-clocked refill, retry backoff, restart identities and audit counts; ZB_OUTBOX_STORM_CLIENTS=500 for fleet run"),
        "outbox_window": ("live",   "a client far from its server is not one round trip per write: through a 23 ms proxy in front of NATS, 300 mutate() calls take less than half of 300 round trips, and every write is accepted"),
        "outbox_backlog": ("none", "native with no CDC tail, native with an idle CDC tail, then TS; 5,000 queued writes each: automatic drain within 60s, no pacing timer or explicit flush, exact original receipts and execution counts"),
        "receipt_faults": ("none", "disposable stack, fault-test build: reset, allocation failures and premature COMMIT before receipts; the completion guard refuses the premature commit, every write has one committed execution and receipt, and the lane keeps operating"),
        "reconcile": ("none", "disposable stack, libzb and zb-client-ts: an indeterminate write that never committed and one that committed while its client was away are each reconciled from the hub (optimistic row removed, committed row kept), a pending write survives the reseed, a published write below the client's GC watermark is answered from its receipt"),
        "receipt_guard": ("none", "disposable PostgreSQL, completion guard: the completion guard holds the exact undecided (principal, ID, fingerprint) set, refuses a COMMIT that skipped receipts or close_guard, compares multisets, survives ROLLBACK TO SAVEPOINT, stays out of the writer's hands"),
        "receipt_boot": ("none", "disposable stack: the completion guard is enabled by default; SQL upgrades preserve receipts and policy; missing privileges and mismatched builds fail before mutation lanes; legacy policy needs explicit one-way enablement; an optional guard-disabled binary is checked with ZB_UNGUARDED_BRIDGE_BIN"),
        "sync_standby": ("none", "no verdict before the synchronous standby has the write: the wait of the COMMIT cancelled, PostgreSQL crashed and restarted, one write and a batch (own PostgreSQL container, nats-server and bridge; needs Docker)"),
        "nats_kill_order": ("none", "NATS is killed while twelve libzb devices write chains: each sends again in the order it wrote, next to none is parked, every write lands once; private stack"),
        "mutation_loss": ("none", "NATS loses writes it acknowledged, then writes and their verdicts (store restored to a copy): libzb and zb-client-ts send them again and PostgreSQL runs each once; private stack"),
        "receipts": ("none", "disposable PostgreSQL: zebridge_private mutation receipts — month derived from the ID, claim/duplicate/conflict/expired/future/invalid, no unfinished commit, concurrent duplicate, legacy sentinel, monotonic minimum, privileges, silent DDL, pruning and pg_dump"),
        "mutation_admission": ("none","a private durable mutation queue: aggregate principal quotas across tables, scoped deduplication, forged headers refused, durable PubAcks and restart recovery; own local NATS, no PostgreSQL"),
        "tenant_names":  ("none", "a client credential cannot learn another tenant's name: stream and consumer listings, other tenants' stream and KV info, wide subscriptions refused, on the hub and behind a leaf; own hub and leaf NATS, no PostgreSQL"),
        "crosstenant_acks": ("none", "crosstenant.py, unchanged, on a private stack with the client grant --init-nats generates: no forged ack (+NXT) reaches the bridge's MUTATIONS worker or another tenant's CDC stream, and a client still acks its own consumer; own nats-server and a private database holding zebridge_user_tenants, no bridge"),
        "writer_rls":    ("none", "the writer role is bound by row-level security or the bridge does not start: the hole shown in the database (alice writes a globex row once the writer has BYPASSRLS), then BYPASSRLS, RLS disabled and table ownership each refuse startup (and --diagnose counts BYPASSRLS), ownership under FORCE ROW LEVEL SECURITY starts (own database, roles and nats-server)"),
        "sensor_revoke": ("none", "a sensor gateway's bearer JWT revoked (bridge --revoke --key, a reload): its live MQTT session is closed, a new MQTT or NATS connection refused, a second gateway of the tenant untouched; --ttl-days sets the lifetime"),
        "leaf_sensor_revoke": ("none", "a sensor gateway on a leaf's MQTT, revoked at the hub: the leaf learns it from its trust feed and closes the gateway's live session, refuses it again, keeps a second gateway; its readings land in the hub's stream"),
        "revoke_full":   ("none",   "the hard kill: --revoke --conf amends the account JWT; reload kicks the live session"),
        "rotate_client_key": ("none", "--init-nats --rotate-client-key: a new client signing key; on reload the old key's JWTs (live, stored or forged) are refused, the new key's connect, the service creds stay (own NATS stack)"),
        "grammar_served": ("bridge", "the embedded grammar served at /grammar and /enroll; a file-free libzb client syncs"),
        "standby":       ("none",   "DATABASE_READER_URL on a hot standby (pg_basebackup on port 15433), DATABASE_WRITER_URL on the primary: the bridge says so, its logical slot is on the standby, bookkeeping on the primary; a client seeds, receives a primary change decoded on the standby, and writes to the primary (own NATS stack)"),
        "telemetry":     ("none",   "HTTP surface"),
        "writable":      ("client", "grants vs published write contract"),
        "mutate":        ("client", "LWW round trip"),
        "replies":       ("client", "every write gets a verdict"),
        "offline":       ("client", "outbox replay by version"),
        "gc_resurrect":  ("none", "a write from before the GC floor cannot resurrect a reaped row: refused by the bridge, PredatesGcWatermark (§10km); the control, with the floor staged behind the deletion, shows the resurrection (own database, nats-server and bridge, needs nats-server)"),
        "nats_py_reconnect": ("none", "the Python readings side (zb_archiver connect) reconnects after a NATS outage longer than nats-py's default 2 minutes; a private nats-server, about 2.5 min"),
        "readings_fetch": ("none", "the native reader of a readings stream (bridge_readings_fetch) against common.reading(): the same awkward and generated payloads decode the same way, chunks cover the stream, an empty range or a missing or pruned stream is reported, and archiver.py leaves the same rows across chunk sizes (a bare nats-server; the last case needs a local S3)"),
        "archiver_native": ("none", "the native readings archiver (bridge_archiver, libzbarchive, the wasm core) against the Python one: the same archive from the same stream, each continuing the other's manifest, a kill between upload and manifest, two at once, a pruned stream, a stream emptied past the archive (purge, expiry), UTC times under TZ=Europe/Paris, a stream that appears late, retention too short, a wrong S3 secret, the C ABI from ctypes, C, Go and Rust hosts, the wasm decoder against common.reading(), no leak in a Debug build (a bare nats-server and a local S3)"),
        "archive_duplicates": ("none", "a resent reading (same sensor, kind and sensor time): kept once in a flush's file by both archivers, twice across two flushes, counted once by the responder with the latest value; needs local S3 (SeaweedFS on :8333) and boto3 + duckdb"),
        "stream_replicas": ("none", "NATS_REPLICAS in a three-member nats-server cluster: one copy by default; 3 for every existing stream after a restart with NATS_REPLICAS=3, each with two current followers; 3 at once for a tenant mapped at runtime; a lone server or an invalid value refuses the boot and says why; the bridge and admission, given the three servers, keep writing and publishing when the one they dial first dies (own databases, three nats-servers, bridge, admission)"),
        "revoke_cluster": ("none", "a revocation reaches every member of a three-member NATS cluster: --revoke --key with SYS_SEED and NATS_URL sends the new account JWT to all; a live session closed, new connections refused; a member down during it refuses the key within the resolver interval once back; a second revocation from a member whose preload predates the first keeps it; a push that cannot reach NATS is said and recovers on the next run; a crash half way through writing the conf leaves the old one whole (bridge fault build, ZB_TEST_WRITE_CRASH); --rotate-client-key with NATS_URL refuses the old key's users on every member (own database and three nats-servers, no bridge)"),
        "decode_fatal":  ("none", "a pgoutput message the bridge cannot decode stops it (fault build, ZB_TEST_DECODE_FAIL): exit non-zero with the message, slot and last acknowledged LSN in the log; nothing of the transaction or behind it published; the stopped slot still holds the changes; the same slot without the fault replays all three and the replica equals PostgreSQL (own database, nats-server, bridge and libzb replica)"),
        "descriptor_unread": ("none", "PostgreSQL goes away between two of the queries behind a table's descriptor (fault build, ZB_TEST_SCHEMA_LOST_FILE): the published descriptor stands, key included, and an online libzb replica keeps its rows, is never re-keyed and follows the next change (own database, nats-server and bridge)"),
        "postgres_behind": ("none", "PostgreSQL comes back on a server that is behind (an asynchronous standby took over) while the bridge stays up: the slot stays within the new WAL and what is written next reaches the stream (own PostgreSQL container and volume, nats-server and bridge; needs Docker)"),
        "replay_whole":  ("none", "what a slot sends again is kept whole: two inserts then an update, each published alone, then the replication connection cut and the bridge killed; the replayed inserts, batched this time, must not end up after an update dropped as a repeat; the replica and the stream's last message hold the newest value (own database, nats-server, bridge and libzb replica)"),
        "walls":         ("none", "the bridge's fixed limits at their edge, in bytes: the longest supported tenant and table publish and build a chain, a tenant over the limit is refused by the database and, as a legacy row, dropped counted and visible in /metrics, /dropped and --diagnose; an error escaping the replication loop ends the process (fault build); SIGTERM ends an idle bridge without an HTTP request (own database, nats-server and bridge)"),
        "tenant_change": ("none", "a row's tenant never changes: an UPDATE moving a row to another tenant is refused with the instruction, one keeping the tenant reaches the replica, a handover as a new row reaches the new tenant with both replicas equal to PostgreSQL, a never-usable legacy tenant is still corrected (own database, nats-server, bridge and two libzb replicas)"),
        "tiebreak":      ("client", "equal versions resolved by the tiebreak column"),
        "clamp":         ("client", "future versions clamped"),
        "intclamp":      ("client", "an integer version column cannot be frozen by one write: a fresh row stores at most 1, an update or a delete at most stored + 1, the verdict says what was stored; the tombstone takes now() (§10fj)"),
        "clockskew":     ("client", "LWW under a lying clock: theft bounded, loss audible, replicas convergent"),
        "crdt":          ("client", "map-of-registers on jsonb: blind replace loses intents, merge-on-stale loses none"),
        "widthguard":    ("client", "row width guard, psql and edge"),
        "rowsize":       ("client", "oversized row → verdict, not suspension"),
        "probe":         ("client", "read the schema, denied the write, once"),
        "reaps":         ("bridge", "sweeper reaps never reach clients"),
        "tenant_kv":     ("bridge", "$KV.tenants exact-key grants"),
        "crosstenant":   ("client", "cross-tenant reach (expected to find the known hole)"),
        "demo_invites":  ("none",  "bridge --demo-invites: GET /demo redirects with a fresh invite (demo-<hex>, tenant demo, the asked lifetime), /health 200, 404 and 405 elsewhere, 20 visitors at once get 20 invites, a silent client holds no one up, a login without the grant answers 503 and keeps serving; needs the dev database with the init SQL applied"),
        "invite_cli":    ("none",  "bridge --invite over a login granted zebridge_inviter: the code alone on stdout, the asked lifetime (1 day by default), refusals (over 30 days, bad names, a revoked principal) writing nothing, a login without the grant told what it lacks, the inviter refused every table; needs the dev database with the init SQL applied"),
        "doctor_output": ("none",  "a dropped table in --diagnose: listed once in the info block 'Dropped, its sync rules kept', named by no warning or error, counted in the preflight's one info line; the open tenant not reported out of the sweeper's reach; needs the dev database and .env.bridge"),
        "readings_roles": ("none",  "the readings roles on a scratch operator stack (its own nats-server, MQTT on): a sensor's bearer JWT publishes its own readings over NATS and MQTT and reads nothing, an archiver reads its tenant's stream and writes its manifest only, a responder reads both and writes neither, --update gives an older store the two keys and keeps every other line"),
        "archive":       ("bridge", "readings to Parquet (examples/16-archive): every reading archived once, a kill between upload and manifest, two archivers (the revision stops one), the stream pruned past the archive refused, the responder counting Parquet + hot tail once while the boundary moves, an archiver and a responder started before their stream waiting for it, a remote S3 without keys refused by name, a responder whose files cannot be fetched stopping with that error, at start and once answering; needs local S3 (SeaweedFS on :8333) and boto3 + duckdb in the venv"),
        "py_serve":      ("client", "zb-python's `serve(tenants, handlers, queue)`: a handler answers from the replica (= PostgreSQL), gets the tenant from the subject, a raising handler answers an error, any JSON goes, and on_change keeps the applied rows without the answered requests"),
        "serve":         ("client", "`serve` in BOTH libraries (§10hp): a responder is a client that answers — one libzb responder and one zb-client-ts responder in ONE queue group, both answering from their own replica, the asks shared, a throwing handler answering an error not a timeout, and a client credential refused the query subscription"),
        "route_crdt":    ("client", "two editors, one route, no lost move (§10ho): two libzb clients of two tenants edit one jsonb map of registers at once — every move survives, the contested key holds the (t, w) winner, both replicas equal PostgreSQL, the reconcile is bounded; the merge is the library's (zb_call mergeRegisters)"),
        "inbox_sniff":   ("client", "the reply inbox as a read boundary (§10hm): a principal is refused the shared `_INBOX.>` and another principal's subtree, keeps its own, and a JetStream reply still reaches it under the narrowed grant"),
        "dyntenant":     ("bridge", "tenant born at runtime"),
        "new_tenant_chain": ("bridge", "a tenant whose rows were written before it existed gets its chain at its first mapping, within seconds, not at the producer's next tick"),
        "unmapped_tenant": ("bridge", "a row for a tenant nobody is mapped to yet is skipped: the bridge keeps running, the slot moves on, the first mapping makes the stream"),
        "invalidate":    ("bridge", "the caches that must notice DDL"),
        "keys":          ("client", "database-allocated keys refused on the write path"),
        "connbudget":    ("bridge", "connection limits"),
        "sweeper":       ("bridge", "tombstone GC boundary"),
        "client_gap":    ("bridge", "a client returns after the tail is gone: gap → re-seed → converge"),
        "filtered_gap":  ("bridge", "a filtered consumer jumps over another table's messages: no gap, no re-seed (§10ja)"),
        "shared_cut":    ("bridge", "every tenant manifest of a tenant table carries its CDC_PUBLIC cut, with or without a tombstone column; an UPDATE in one tenant's rows cuts that pair"),
        "shared_gap":    ("bridge", "a CDC_PUBLIC gap re-seeds tenant-scoped tables too — their shared rows ride it"),
        "collist":       ("bridge", "publication column lists (§10ff): a STORED tsvector and a column the DBA leaves out never travel — publication, descriptor, a libzb replica, CDC, a client write and the audit agree; a stray second publication with a narrower list cannot shrink the descriptor; zebridge_enable refreshes the list after ADD COLUMN. SECURITY.md's column-list claim is proven HERE — it asserts, so it belongs in the battery, not in manual"),
    },
    "owns": {
        "incarnation_clients": ("bridge", "both client decisions: a stamped edit queued offline, a withheld descriptor (identity unknown) refuses a second edit with the row and outbox untouched, the first keeps its ID and stamp across a restart and gets one TableIncarnationChanged verdict, the replacement row intact; both clients"),
        "recreate_incarnation": ("bridge", "a queued write belongs to its table incarnation: an offline UPDATE of row K across a DROP + CREATE with a new K must be refused (TableIncarnationChanged), not applied to the replacement row; the zebridge_reseed control (same incarnation) stays eligible; both clients"),
        "offline_reseed_delete": ("bridge", "offline edits across a gap re-seed: the full lands with the edits still pending (bridge stopped), the edit of a kept row is laid over the seed and applied, the edit of a row deleted upstream invents nothing and ends as row_deleted, replica equals PostgreSQL; both clients"),
        "late_tenant": ("bridge", "a running client gets its first private assignment through its original handle (no private assignment -> tenant A added beside the open one): a public CDC change before; after, A's seed and a later private change, B's probe never; a /renew control proves the grants; both clients; compose dev stack (ZB_NATS_CONTAINER)"),
        "bridge_nats": ("none", "the bridge and NATS: waits at boot and during an outage, SIGTERM drains or exits with NATS down, a ring full 30 s stops it and a supervisor's restart recovers; private stack"),
        "nats_power_loss": ("none", "NATS loses the writes it acknowledged since its last fsync (store restored to a copy): the bridge's confirm hold keeps the slot behind, the replay restores them, and every client (libzb and zb-client-ts) equals PostgreSQL: online, offline, fresh, just seeded, idle past another table's messages, seeding from a surviving manifest; private stack"),
        "tail_restart": ("none", "libzb and zb-client-ts keep their tail consumers in NATS's memory (mem_storage), and a NATS restart, which forgets them, costs no row; private stack"),
        "pg_distance": ("none", "PostgreSQL 30 ms away (netem.py): how many round trips the replication loop, and every tenant's rows behind it, waits for each access opened or closed, column added, and first row of a tenant nobody is mapped to; private stack"),
        "enroll_pool": ("none", "/enroll and /renew on pooled writer connections: one connection for sequential renewals, at most 32 for a burst and none after a minute; a killed connection is not an error; revoked, purged, unmapped and unknown keys refused at the next request; a lock held too long is a 503 that leaves the invite unspent, not a 403; one code redeemed once by a burst; fewer permits under an old writer limit of 20; disposable PostgreSQL database and NATS"),
        "many_tenants": ("none", "600 tenants on 4 KB events: the bridge stays up and starts again, a new tenant costs no question about the others, a principal in too many is named, a readings stream lost with NATS away is made again; private stack"),
        "truncate": ("none", "a TRUNCATE in PostgreSQL empties the replicas, connected and new (libzb, TS), parent and child re-seeded once each, with the bridge down too, and asked again when PostgreSQL refuses"),
        "late_write": ("none", "a write made before a snapshot's cut and stored after it (an outbox, an outage) is in the next delta: new and returning replicas (libzb, zb-client-ts) equal PostgreSQL; private stack"),
        "producer_quiet": ("none", "the snapshot producer asks once per table which tenants changed: quiet tenants cost no round trip to a PostgreSQL 29 ms away, and every kind of change (a row, a lost manifest or object, a pruned stream, a reseed, a column, the open tenant, a TRUNCATE, a policy that hides rows) still reaches the tenants it concerns"),
        "producer_watch": ("none", "between two rounds the snapshot producer reads every stream from one list (308 streams, two pages), asks about none by itself, and still cuts again for the tenant whose stream was pruned past its cut"),
        "consumer_limit": ("none", "a snapshot stream at NATS's consumer limit: libzb and zb-client-ts ask a handful of times, leave a handful of consumers, and seed once there is room; private stack"),
        "leaf_fence": ("none", "a fence taken from a seeding leaf's chain, by libzb and zb-client-ts; a leaf whose objects are missing or whose manifest is stale sends the client to the hub's chain; private hub and leaf"),
        "delta_revalidate": ("none", "a reconnecting client checks the manifest it applies, not only the one it chose: a base published in between is refused and the CDC replayed (libzb, zb-client-ts); a bare nats-server"),
        "idle_check": ("none", "a message NATS stores between an idle client's two questions (what waits for me? where does the stream end?) is applied, not taken for a redelivery, by libzb and zb-client-ts; a stream carrying only other tables' messages still moves the position; private stack and fault libzb"),
        "silent_nats": ("none", "an idle client whose check NATS does not answer keeps its consumer (an election is not a lost consumer); one deleted on the server is replaced, by libzb and zb-client-ts; private stack"),
        "seed_boundaries": ("none", "an open transaction crosses a snapshot cut; after a plain full commits, both clients replay the next update and delete and match PostgreSQL on the original anchor; private stack and fault libzb"),
        "tenant_notice": ("bridge", "the membership notice: a tenant added in PostgreSQL reaches the principal on mutation_ack.<principal>.tenants once its key holds it; a bridge stopped between the key and the notice (fault build, ZB_TEST_TENANT_NOTICE_EXIT) replays the roster row at its restart and the notice reaches the same, never-dropped connection; compose dev stack (ZB_NATS_CONTAINER)"),
        "incarnation_gate": ("none", "the bridge's incarnation gate with stamped payloads, private stack with admission and the fault build: legacy and malformed stamps, a DROP waiting on the gate's lock, receipts winning over a recreate (and a fingerprint conflict), old stamps and dropped tables rejected TableIncarnationChanged, a mixed batch, a parked release, retryable permission and catalogue failures, preflight, the descriptor switch"),
        "ingress_ordering": ("none", "ordered parent/child: held parent with one/four lanes; successor durably parked while another client commits; disposable PostgreSQL/NATS"),
        "ingress_arrival": ("none", "ordered successor arrives before admission-refused parent; immutable resend releases it; single-lane rate-limit control; disposable stack"),
        "parked_far": ("none", "1,000 writes wait for a lost one while NATS is 6 ms away: all answered in seconds (private stack)"),
        "definition_kept": ("none", "a migration reaches every client although the bridge is killed after it, and after a client's link was down (private stack)"),
        "prepared_ddl": ("none", "1,500 chained writes while their table is migrated three times: the lanes' prepared statements follow (private stack)"),
        "ingress_release": ("none", "ordered park/release across restart, duplicate window, batch rollback, rejected parent and unknown predecessor; --fault-bridge additionally tests commit-before-verdict crash"),
        "bridge_kill_inflight": ("none", "the bridge killed while it holds 80 chained writes: the next one gets them back at once (under 4 s, not after the 10 s ack wait) and before anything newer, none parked; a start interrupted in between is put right (private stack)"),
        "vanished_writer": ("none", "a session of the writer role silent inside a transaction, as a vanished bridge leaves one: a device's write to the same row lands once PostgreSQL has dropped it (5 s, a setting of the role), and its half-done change is undone (private stack)"),
        "ingress_affinity": ("none", "the ingress dispatcher under a held lane: one client's chain fills its lane past the queue while an unrelated client commits elsewhere; a hold longer than the ack wait redelivers nothing; a clean stop with full queues and a kill -9 with queued writes both apply everything exactly once; disposable stack, 4 lanes"),
        "ingress_refused": ("none", "PostgreSQL 50 ms away, 200 writes waiting: two refused ones (at once, or only at COMMIT) do not slow the 198 others, which stay in order and are written once; a write alone takes under four round trips"),
        "ingress_ack_limit": ("none", "the mutation durable's explicit max_ack_pending 2048: created with it; an existing durable at the old default 1000, with unacked and undelivered writes, raised in place (same durable, other settings unchanged, every write settled once); a restart changes nothing; another value or a refused update stops the boot (exit 1) and leaves the durable as it was; disposable stack, 2 lanes"),
        "ratelimit":     ("bridge", "the ingress rate limit: bob floods 200 writes, the excess is served at the rate (NAK'd and redelivered, one verdict each), alice in another tenant is answered within 2 s during the flood, libzb holds its outbox and loses nothing; starts its own probe with the limit set, so it OWNS the only bridge (§10fk)"),
        "sizing":        ("bridge", "BASE_BUF / ring sizing refusals"),
        "endpoint":      ("bridge", "one NATS address"),
        "credentials":   ("bridge", "no admin fallback; principal enforced"),
        "downtime":      ("bridge", "slot resume across kills"),
        "decode_integrity": ("bridge", "zero-copy decode never aliases"),
        "genproducer":   ("bridge", "chains: full, delta, prune"),
        "chain_kill":    ("bridge", "kill -9 mid-chain-build: the manifest never names a missing object"),
        "txn_kill":      ("bridge", "kill -9 mid-transaction: the unacked transaction replays whole, no loss"),
        "stream_full":   ("bridge", "a full stream refuses publishes: retry budget, deliberate stop, lossless restart"),
        "shrink":        ("bridge", "BASE_BUF lowered under stored data: the shrink-gated scan warns at boot"),
        "legacybait":    ("bridge", "pre-guard oversized rows"),
        "suspension_lift": ("bridge", "a row_too_large suspension lifts live once its cause is gone"),
        "livebirth":     ("bridge", "a table born and enabled while running"),
        "fleet":         ("bridge", "clients' heartbeats → per-client lag on /metrics; every slot inventoried"),
        "race":          ("bridge", "24 writers against ingress"),
        "adversarial":   ("bridge", "fuzz the two untrusted entry points"),
        "chaos":         ("bridge", "broker kill, backend kill, socket exhaustion"),
        "outage_matrix": ("none", "what an outage of one component does, as the README states it, on a private stack with admission on and a real libzb client: the bridge down (changes stop, a write is queued and not executed), mutation admission down (a write cannot enter, CDC flows, the outbox keeps it), the sweeper down (cleanup pauses), the hub NATS down (the replica reads locally, the write waits, the bridge survives), PostgreSQL stopped (bridge and gateway stay up), a rolling restart of all four; each time the replica equals PostgreSQL and the outbox is empty when the component is back (own database, nats-server and bridge, needs nats-server)"),
        "gc_isolation": ("none", "one database, one GC floor, one sweeper: the database refuses a lower floor, a delete and a truncate and a re-applied init keeps it; a zero or sub-second retention is refused even with the override; a second, a shorter-retention and a --once sweeper idle while the owner works; the owner's backend is terminated and one session holds the lock again, the floor never decreasing; a retention increase leaves the floor, a decrease moves it and reaps; a stale write held in a trigger after passing the guard makes the advance wait and the deleted row stays gone, and the same interleaving without the floor lock resurrects it; a tombstoned family is reaped children first in bounded batches and the streams hear nothing (own database, nats-server and bridge, needs nats-server)"),
        "rls_visibility": ("none", "the reader's row-level-security policies cannot shrink a snapshot silently: USING (false) after startup, no reader policy and a restrictive policy each block the pair, keep the previous chain, leave an unrelated table publishing, show in log, /metrics and --diagnose, and resume when repaired; a policy change while a build is parked; an empty table still publishes an empty full (own NATS and scoped probe bridge, needs nats-server)"),
        "nats_outage":   ("bridge", "broker down for minutes: the bridge waits (no retry budget spent), the same process resumes, nothing lost"),
        "slot_loss":     ("bridge", "slot invalidated: refused at boot, recovered as a new feed, clients re-seed"),
        "slot_contest":  ("bridge", "two bridges, one slot: the loser refuses cleanly and leaks nothing"),
        "one_bridge":    ("none",   "one bridge per database: a second one, its own slot, on its own publication or on the same, refuses to start, names the running one and leaves no slot behind; a spare on the same slot takes over when the first is killed; of two started together one is left (private stack)"),
        "pubname":       ("none",   "the publication is named, never defaulted (it boots bridges of its own, which a running one refuses)"),
        "revoke_purge":  ("none",   "--revoke --purge: libzb and zb-client-ts delete their replica and identity, live and on return; /renew says purge; a plain revoke leaves them (own NATS stack and probe bridge, §10kn)"),
        "jwt_renew":     ("none",   "hostile renewal timestamps refused without a crash, then a valid signed renewal; 40 s JWTs: libzb and zb-client-ts stay connected 100 s and keep receiving (two renewals each); a stored clock estimate 2 h ahead (stamp refused with the bridge's time, re-stamped) and 2 h behind with the JWT expired (NATS refuses, renewed anyway): both reconnect; after --rotate-client-key, both renew onto the new key (own NATS stack, §10kr)"),
        "nats_move":     ("none",   "a bridge moved to another NATS on the same slot: one forced full per recorded chain on an empty NATS and again on the way back to the old one (its manifests a generation behind), every manifest naming PostgreSQL's latest generation with its full in the store; a restart on the same NATS forces and builds nothing (own NATS stack, §10kz)"),
        "migrate_new_parent": ("none", "a migration adds a shared table and a foreign key to it from a table in use: 12 clients (both libraries; online, offline, new; following both tables or only the old one) and a device with queued writes equal PostgreSQL (private stack)"),
        "vanished_nats": ("none",   "the NATS address the bridge uses goes silent without closing anything, as a vanished machine: a device's write lands within 30 s through the next address, and both clients get a new row within 60 s (private stack)"),
        "jwt_expiry":    ("bridge", "enroll with a tiny TTL: full invite-code bootstrap, then the read door closes audibly"),
        "churn":         ("bridge", "65 reconnect cycles (50 NATS, 15 PG, wasp swarms): RSS/fd/threads flat, counters honest, one client converges"),
        "stream_wipe":   ("bridge", "a CDC stream deleted wholesale: bridge stops, boot recreates, client resets and converges"),
        "pg_restart":    ("bridge", "PostgreSQL stopped and restarted: patient retry, resume from the slot, no loss"),
        "matrix":        ("bridge", "PG and NATS failing and returning in every order; the 3am case on top"),
        "sweeper_restart": ("bridge", "PostgreSQL restarts under a running sweeper: reconnect re-arms statements, principal, UTC"),
        "cascade":       ("bridge", "NATS gone under a steady feed: ring fills, bridge halts, WAL dams behind the slot, then drains"),
        "client_kill":   ("bridge", "kill -9 the client's HOST mid-seed: the SQLite file survives, the re-seed converges"),
        "migrate_both":  ("bridge", "every migration shape (add/rename/drop/volatile default/re-key/drop table) under libzb AND zb-client-ts at once"),
        "column_flood":  ("bridge", "a migration grows a table past MAX_COLUMNS: suspended not crashed, writes meanwhile dropped, the restart re-detects and re-seeds both clients"),
        "rekey_two_parents": ("bridge", "two parents re-keyed in one transaction, a child referencing both: one epoch bump each, both clients converge"),
        "offline_migrate": ("bridge", "both clients OFFLINE across ADD / DROP COLUMN with a write queued: reopen, migrate, settle the write, equal PostgreSQL; caught the width guard naming a dropped column (§10ko)"),
        "rekey_offline": ("bridge", "both clients OFFLINE across a re-key and the writes after it: reopen on the same files, meet the new key and epoch at once, converge"),
        "cascade_held":  ("bridge", "a two-level cascade delete while the middle rows are HELD in the inbox: no ghost, no orphan, both replicas equal PostgreSQL"),
        "tombstone_children": ("bridge", "a parent's tombstone is refused while a live child references it; children first, then the parent; a cascade into a tombstone table refused at enable and at DDL (the reap of a family is gc_isolation §7)"),
        "dependent_writes": ("bridge", "a rejected write costs that write only: a parent refused by the server (23514), its child then refused by the foreign key (23503), an unrelated parent and child written after both applied; the replica reverts the two refused rows, both clients"),
        "ordering_modes": ("bridge", "ordering modes per write, both clients: a held parent P, two children after(P) queued behind it on its lane, and an independent write from the same client accepted on another lane while P is held; then P and both children accepted, one receipt each"),
        "revoke_midseed": ("bridge", "a principal revoked while its re-seed is in flight: the mapping rung (seed completes, writes die) and the full hammer (session kicked mid-download, no partial table, cause named); a witness untouched"),
        "suspension_reasons": ("bridge", "every refusal reason: the registry's row and the published descriptor say the same thing, live and at boot; each lifts when fixed"),
        "rebuild_kill":  ("bridge", "a client killed at every point of a local rebuild and of a re-key: each leftover state converges on reopen, both clients"),
        "outbox_break":  ("bridge", "the application tries to damage the client's bookkeeping through query(): every write refused on both clients, the queued write survives and lands"),
        "write_stale":   ("bridge", "writes queued while the bridge is down, delivered after a DROP COLUMN, a new NOT NULL column and a re-key: verdicts, reverts, no ghost rows, both replicas equal PostgreSQL"),
        "rebase_stale":  ("bridge", "an UPDATE judged stale is rebased when its columns are disjoint from the winner's (both clients, verdict before and after the echo, a slow clock, a queued offline write), dropped and surfaced when they overlap"),
        "registers":     ("bridge", "a jsonb register column merged by PostgreSQL: a late offline write built on an old doc keeps the other editor's newer register (control: without the merge it rolls it back)"),
        "shared_record": ("bridge", "example 15 played mechanically: three editors (two offline) and an outsider, the README's timeline on five columns and on five registers of doc; PostgreSQL and every replica end at the expected values, carol told she lost rating"),
        "duckdb_replica": ("bridge", "a DuckDB replica: libzb with engine duckdb — the table from the descriptor's pg block in DuckDB's types, the seed through the appender, CDC, a client write with arrays, bytes and a vector, typed cells; then DuckDB opens the file for a group-by and a Parquet export (§10fl); owns its stack, PostgreSQL with PostGIS and pgvector in Docker (pg-ext.Dockerfile, built on first run), so it needs Docker and DuckDB installed"),
    },
    # Regressions for a known, unfixed bug: each asserts the desired outcome, so it exits 1 today.
    # Kept out of `owns` (and `all`) so that group stays a signal; here exit 1 counts as expected,
    # and an unexpected pass fails the group: the fix landed, move the scenario to `owns`.
    "known_red": {
    },
    "manual": {
        "recreate_recovery": ("none", "before a release: the recovery model, one private stack per check (--check N, 1 to 20; several need the fault builds of libzb and the bridge); many minutes"),
        "soak_smoke": ("none", "before a storm/soak.py run: the soak on a private stack in minutes; a replica that lost rows is caught"),
        "ramp_smoke": ("none", "before a storm/ramp.py run: 110 clients on a private stack, a cut, a replica that lost rows, a guard that stops the run"),
        "ingress_baseline": ("none", "paused-consumer backlog baseline, 1/10/100/500 connected publishers and 1/8 ingress lanes; three rounds, optional diagnostic binary and mixed traffic; requires --log-dir, see --help"),
        "firehose_topology": ("none", "the firehose with N TLS consumers attached, topology 2 (TLS on nats-server, bridge tls://) vs topology 1 (plain nats-server, HAProxy terminates the clients' TLS): chain margin, cuts, CPU per process (§10gb); ~10 min"),
        "firehose_tls":  ("none",   "the §10eu firehose isolated, plain vs TLS: does the producer keep its chain on a pruning CDC stream (margin sampled every second, early cuts, fallen cuts, build and upload times)? §10ga; ~10 min, stop other bridges first; --runs transport:index:defer:async picks each run (§10gd–§10gf), --preload static rows, --verify seeds the final chain in Python and compares with PostgreSQL; reports RSS, slot lag, WAL written (§10gg)"),
        "burst_tls":     ("none",   "the 2M-row burst, plain vs TLS between the bridge and NATS, isolated (scratch DB, scratch nats-servers, own slot): events/s, CPU, and the full chain's upload (§10fz); minutes, stop other bridges first; --runs=tls:on,tls:off compares the version index, with the WAL written (§10ge)"),
        "tls_cost":      ("none",   "what TLS costs on the bridge's hop to NATS: acknowledged JetStream publishes with nats.zig, plain vs TLS nats-server on localhost, three message sizes, msgs/s and CPU (§10fy); minutes"),
        "gen_follow":    ("none",   "counted ids against the chain: an emitter inserts ids 1..N into a tenant table while CDC_PUBLIC prunes; four libzb clients come and go (fresh, offline 30 s, offline 120 s, and the longest-online one reconnecting after CDC_PUBLIC pruned past its position); each must equal PostgreSQL, catch-ups over 10 s flagged; ~6 min, isolated (scratch DB, scratch nats-server, own slot)"),
        "incremental":   ("none",   "the returning client on an incremental chain: away a moment (deltas), across checkpoints (no base), past the chain (the base), past the gc watermark with a REAPED delete (the base, and no ghost row) — §10gs-§10gv"),
        "version_index": ("none",  "what zebridge_enable's version index costs the writes (seconds, WAL, HOT updates, sizes) and saves the producer (exists check, delta query), none vs btree vs brin, on its own scratch PostgreSQL (§10gd); ~10 min"),
        "speed":         ("bridge", "2M-row benchmark — hours of machine, not a verdict"),
        "arrays":        ("live",   "arrays as JSON text on the wire: a SQLite replica reads them with json_extract, a PGlite replica holds native arrays from the same wire, writes with arrays from both clients land as native arrays and echo in each engine's shape, the audit agrees (§10ey)"),
        "darktail":      ("live",   "one unreadable stream does not stall the others (§10fq): a throwaway tenant's stream deleted under a live tail — the other tenant's row still arrives, no poll fails or stalls, the report names the tenant unreadable, and it recovers on its own once the stream is back"),
        "membership":    ("live",   "a principal in several tenants (§10fn): a second invite is a join (JWT tags from the roster, $KV.tenants a set), libzb seeds one chain per tenant into one table and reads one stream per tenant, writes to each member accepted / a stranger and a tenant-less write refused, leave/join at runtime, a join outside the JWT refused, one roster row gone is a leave and the last is the ban; follows the map example's pois table"),
        "vectors":       ("live",   "pgvector and bit(n) on the wire: vector/halfvec/sparsevec/bit as BLOBs sqlite-vec reads as they are (vec_distance_L2, vec_bit), varbit as text, a client's bytes back in pgvector's text form, the audit, a PostgreSQL replica with pgvector's own types; needs pgvector on both databases and sqlite-vec in the venv (§10fg)"),
        "seed_stream":   ("live",   "the streaming seed: libzb with seedStreaming holds one chunk of rows, never the inflated chain object — two seeds of the 3 M-row test_types chain in their own processes, same rows and checksum, peak RSS a fraction (§10fh)"),
        "pgreplica":     ("live",   "a PostgreSQL replica: libzb with dbUrl — the table from the descriptor's pg block, the seed, CDC, a client write with arrays, bytes and a point, all native in the replica; needs the zb_replica database with PostGIS (§10fd)"),
        "blobs":         ("live",   "bytes end to end: a bytea tile and a PostGIS point — BLOB in the replica, seed and CDC byte-exact, a client's write lands as the same bytea and point, the Node client and the audit agree; needs PostGIS (§10ex)"),
        "cdc_wall":      ("live",   "the wall: a client whose position fell off a pruned CDC stream — the count valve with the chain inside the window (re-seed, agree), the age under the 2 × cadence floor (doctor, boot and fleet monitor say so; no resume past the hole), the bridge down longer than the age; runs its own bridge on the live slot, stop yours first (§10eg)"),
        "drip":          ("live",   "the wasp: a create/update/delete trio on test_types every 200 ms for hours against the running stack, invariants checked every minute (PG == both replicas, outboxes empty, no refused verdict, RSS flat, tombstones bounded), the sweeper run hourly"),
        "swarm":         ("bridge", "the 100-client hour: 50 node + 49 python + 1 PGlite, ~160 mut/s, faults, whole-replica equality"),
        "stamp":         ("bridge", "the capacity stamp: saturated, fault-free, flat applied-rate for 3 minutes"),
        "burst":         ("none",   "throughput driver, leaves rows behind"),
        "leaksoak":      ("bridge", "macOS leaks soak"),
        "objstore_race": ("bridge", "40 MB get/put race"),
        "tls":           ("none",   "TLS against the vendored nats.zig — optional for the colocated topology"),
    },
}


def derived_env() -> dict:
    """What `scripts/zb-derive-env.py` prints (`export K=V` lines): the POSTGRES_*
    role names/passwords and OPEN_TENANT the SQL templates interpolate. Without them a
    rendered template carries `CREATE USER  WITH PASSWORD ''` (measured: pubname)."""
    out = {}
    try:
        text = subprocess.run([PY, str(ROOT / "scripts" / "zb-derive-env.py")], capture_output=True, text=True, cwd=ROOT).stdout
    except OSError:
        return out
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("export "):
            line = line[7:]
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip("'\"")
    return out


def gc_floor() -> tuple[str, int] | None:
    """(the GC floor, seconds behind now()) of the database the scenarios use, or None if unreadable."""
    code = ("import zb; print(zb.psql(\"SELECT watermark || '|' || extract(epoch FROM now() - watermark)::bigint "
            "FROM public.zebridge_gc_watermark\", quiet=True))")
    out = subprocess.run([PY, "-c", code], cwd=HERE, env=env_for("bridge"), capture_output=True, text=True).stdout.strip()
    try:
        stamp, behind = out.rsplit("|", 1)
        return stamp, int(behind)
    except ValueError:
        return None


def bridge_answering() -> bool:
    """Whether something answers HTTP on the long-running bridge's port (BRIDGE_PORT, 27434)."""
    import urllib.error
    import urllib.request
    port = os.environ.get("BRIDGE_PORT", "27434")
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{port}/status", timeout=2).close()
        return True
    except urllib.error.HTTPError:
        return True   # it answered
    except (urllib.error.URLError, OSError):
        return False


DERIVED = None


def env_for(role: str) -> dict:
    """⚠️ The role OVERRIDES `NATS_CREDS`, it never inherits it: `.env.bridge` carries
    `bridge.creds`, and a client scenario that inherited it ran as the bridge — every
    confinement check passed while proving nothing, and crosstenant found the whole
    world reachable (measured 2026-08-29). `ZB_CLIENT_CREDS` picks the client."""
    global DERIVED
    if DERIVED is None:
        DERIVED = derived_env()
    env = dict(os.environ)
    for k, v in DERIVED.items():
        env.setdefault(k, v)
    # The S3 keys scripts/dev/up.sh generated for its SeaweedFS (archive, readings_roles, readings_fetch read them through
    # S3_KEYS): found here, so that running the group needs no export. A key file of the user's own wins.
    s3_keys = ROOT / "scripts" / "dev" / "state" / "s3.json"
    if s3_keys.exists():
        env.setdefault("S3_KEYS", str(s3_keys))
    # ⚠️ `info`, overriding whatever .env.bridge carries. At debug the bridge warns that
    # per-event hot-path logging costs ~4x CPU (so any timing a scenario measures is
    # invalid), and the client dumps raw payloads — a 5.4 MiB compressed chain object
    # landed in a scenario log as binary and made it ungreppable. ZB_LOG_LEVEL overrides.
    env["LOG_LEVEL"] = os.environ.get("ZB_LOG_LEVEL", "info")
    if role == "bridge":
        env["NATS_CREDS"] = str(CREDS / "bridge.creds")
        env.pop("ZB_PRINCIPAL", None)
    elif role == "client":
        env["NATS_CREDS"] = os.environ.get("ZB_CLIENT_CREDS", str(CREDS / "omar.creds"))
    return env


def main() -> int:
    # now, not at the malformed entry: one ended a battery two hours in, 66 scenarios not run
    bad = [f"{g}/{n}" for g, d in GROUPS.items() for n, v in d.items() if len(v) != 2]
    if bad:
        sys.exit(f"GROUPS: not (role, note): {', '.join(bad)}")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("group", nargs="?", choices=[*GROUPS, "all"], default="offline")
    ap.add_argument("-k", action="append", default=[], help="only scenarios whose name contains this")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--no-preflight", action="store_true", help="skip the check that the database has the GC-floor functions")
    ap.add_argument("--logs", default=os.environ.get("TMPDIR", "/tmp"), help="where per-scenario logs go")
    ap.add_argument("--bridge-log", default=os.environ.get("ZB_BRIDGE_LOG"),
                    help="the long-running bridge's log file: what it wrote during each scenario is saved beside that "
                         "scenario's log (zb-scenario-<name>.bridge.log) and its error lines counted. Start the bridge with "
                         "`> FILE 2>&1` (not a pipe into tee: Ctrl-C would kill tee too and cut the bridge's graceful stop short). "
                         "Many scenarios provoke errors on purpose; this says which one did")
    a = ap.parse_args()
    if a.list:
        for g, items in GROUPS.items():
            print(f"{g}:")
            for n, (role, note) in items.items():
                print(f"  {n:18s} {role:7s} {note}")
        return 0
    groups = ["offline", "live", "owns"] if a.group == "all" else [a.group]

    def drop_probe_slot() -> None:
        """The probes' slot, `zb_probe`, is left behind by every owns scenario. Inactive,
        it retains WAL until PostgreSQL invalidates it (10 GB here), and check.py reports
        it as the orphan it is — the one red in an otherwise green live group. The
        runner owns the probes, so it owns their slot: dropped, when inactive, before
        and after each group. Never the long-running bridge's."""
        subprocess.run([PY, "-c", "import zb; zb.psql(\"SELECT pg_drop_replication_slot('zb_probe') "
                        "FROM pg_replication_slots WHERE slot_name = 'zb_probe' AND NOT active\", quiet=True)"],
                       cwd=HERE, env=env_for("bridge"), capture_output=True)
    if a.group == "manual":
        print("manual scenarios are listed, not run: see --list"); return 0

    def preflight() -> bool:
        """Before a group that touches the stack: the init SQL on this database is the one the binaries
        expect. The bridge reads the GC floor inside every write's transaction through
        `zebridge_gc_floor_acquire()` and refuses writes (`GcFloorUnavailable`) while it is missing, and the
        sweeper needs the other two: a database whose init was not re-applied after the GC-floor change would
        fail every writing scenario for a reason none of them names."""
        want = ("zebridge_gc_floor_acquire()", "zebridge_gc_advance(double precision,bigint,integer)", "zebridge_gc_sweeper_lock()")
        code = ("import zb; " + "; ".join(
            f"print('{w}', zb.psql(\"SELECT to_regprocedure('public.{w}') IS NOT NULL\", quiet=True))" for w in want))
        out = subprocess.run([PY, "-c", code], cwd=HERE, env=env_for("bridge"), capture_output=True, text=True).stdout
        missing = [l.rsplit(" ", 1)[0] for l in out.splitlines() if l.strip() and l.rsplit(" ", 1)[-1] != "t"]
        if missing or not out.strip():
            print("preflight: the database does not have the GC-floor functions (" + (", ".join(missing) or "could not ask") + ").\n"
                  "  Re-apply init.core.template.sql and init.write.template.sql (bridge --init-sql), then run again.\n"
                  "  --no-preflight skips this check.")
            return False
        # The baseline the scenarios assume: the fixture tables and the principals' tenants. They come from
        # scripts/reprovision.py (neither up.sh nor the init SQL creates them), and without them the first
        # scenarios fail on "relation public.test_types does not exist" and, in the bridge log, "no tenant for
        # a write … principal 'omar' is unset or not in zebridge_user_tenants" - one cause, many scenarios.
        base = subprocess.run([PY, "-c", "import zb; print(zb.psql(\"SELECT (to_regclass('public.test_types') IS NOT NULL) || ',' || "
                               "(SELECT count(*) FROM public.zebridge_user_tenants WHERE principal = 'omar')\", quiet=True))"],
                              cwd=HERE, env=env_for("bridge"), capture_output=True, text=True).stdout.strip()
        if base and base.split(",")[0] != "true" or base.endswith(",0"):
            print("preflight: the baseline is missing (" + ("no public.test_types table" if not base.startswith("true") else "no tenant mapping for 'omar'") +
                  ").\n  Run scripts/reprovision.py, then restart the bridge: it republishes every schema at boot.\n"
                  "  --no-preflight skips this check.")
            return False
        holders = subprocess.run([PY, "-c", "import zb; print(zb.psql(\"SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=23106 "
                                  "AND objid=1 AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())\", quiet=True))"],
                                 cwd=HERE, env=env_for("bridge"), capture_output=True, text=True).stdout.strip()
        if holders not in ("", "0"):
            print("preflight: a sweeper holds the database's sweeper lock. Scenarios that start a sweeper of their own "
                  "(sweeper*, reaps, drip, tombstone ones) refuse to run beside it; stop it for the run if you want them.")
        return True
    if any(g != "offline" for g in groups) and not a.no_preflight and not preflight():
        return 2
    results = []
    floor = gc_floor() if any(g != "offline" for g in groups) else None
    if floor and floor[1] < 2700:
        # The floor never goes down, and the scenarios stamp their writes minutes behind now (mutate 10,
        # replies and intclamp a few, offline up to 40): with the floor this close, the bridge refuses them
        # as PredatesGcWatermark and each scenario fails for a reason it does not name.
        print(f"\n  ⚠️  the GC floor is at {floor[0]}, only {floor[1] // 60} min behind now. Writes older than that are "
              "refused (PredatesGcWatermark), so scenarios that write 'a few minutes ago' will fail. The floor cannot be "
              "lowered: reset the database (scripts/dev/down.sh --clean) and do not run a sweeper with a short "
              "GC_THRESHOLD_MS against it.\n", flush=True)
    for g in groups:
        if g == "owns" and bridge_answering():
            # Each owns scenario starts a probe bridge and refuses to run beside another, so with the
            # long-running bridge up the group is ~50 identical failures ("another bridge is running").
            # `run.py all` is offline + live + owns in one go: the live group needs the bridge, this one
            # must not have it.
            print(f"\n  ✗ owns: a bridge answers on :{os.environ.get('BRIDGE_PORT', '27434')}. These scenarios start their own and "
                  "refuse to run beside another one: stop it, then `run.py owns`.", flush=True)
            results.append((g, "(group not run)", 1, 0.0, "-"))
            continue
        if g != "offline":
            drop_probe_slot()
        for name, (role, note) in GROUPS[g].items():
            if a.k and not any(k in name for k in a.k):
                continue
            log = pathlib.Path(a.logs) / f"zb-scenario-{name}.log"
            bridge_log = pathlib.Path(a.bridge_log) if a.bridge_log else None
            log_from = bridge_log.stat().st_size if bridge_log and bridge_log.exists() else None
            t0 = time.monotonic()
            with open(log, "w") as f:
                rc = subprocess.run([PY, str(HERE / f"{name}.py")], env=env_for(role), stdout=f, stderr=subprocess.STDOUT, cwd=ROOT).returncode
            dt = time.monotonic() - t0
            expected = (rc == 1) if g == "known_red" else (rc == 0)
            results.append((g, name, 0 if expected else (rc or 1), dt, log))
            note = {1: "known defect reproduced", 0: "now passes: the fix landed, move it to owns", 2: "harness could not set up",
                    3: "UNEXPECTED failure, not the known defect"}.get(rc, "unexpected exit") if g == "known_red" else ""
            print(f"  {'✓' if expected else '✗'} {g}/{name:18s} rc={rc:<3d} {dt:6.1f}s  {log}" + (f"  ({note})" if note else ""), flush=True)
            if floor and g != "offline":
                after = gc_floor()
                if after and after[0] != floor[0]:
                    if after[1] < 2700:
                        print(f"      ⚠️  GC floor moved: {floor[0]} → {after[0]} ({after[1] // 60} min behind now). It never goes down; "
                              "the scenarios after this one that stamp older versions are refused (PredatesGcWatermark)", flush=True)
                    else:
                        # a sweeper pass at its normal retention: forward by minutes, still days behind now
                        print(f"      GC floor moved forward to {after[0]}, still {after[1] // 60} min behind now: harmless", flush=True)
                    floor = after
            if log_from is not None and bridge_log.exists():
                with open(bridge_log, "rb") as bf:
                    bf.seek(log_from)
                    written = bf.read().decode("utf-8", "replace")
                errors = sum(1 for line in written.splitlines() if "error(" in line or "🔴" in line)
                if written:
                    sliced = pathlib.Path(a.logs) / f"zb-scenario-{name}.bridge.log"
                    sliced.write_text(written)
                    print(f"      bridge log: {errors} error line(s), {len(written.splitlines())} line(s) → {sliced}" if errors
                          else "      bridge log: no error lines", flush=True)
    if any(g != "offline" for g in groups):
        drop_probe_slot()
    failed = [r for r in results if r[2] != 0]
    if groups == ["known_red"]:
        # Worded so a green run cannot read as "ordering fixed": it means the defects are still there.
        print(f"\n{len(results) - len(failed)}/{len(results)} known defect(s) reproduced" + (f"; not as expected: {', '.join(r[1] for r in failed)}" if failed else ""))
    else:
        print(f"\n{len(results) - len(failed)}/{len(results)} passed" + (f"; failed: {', '.join(r[1] for r in failed)}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

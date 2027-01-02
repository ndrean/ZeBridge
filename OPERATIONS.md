# Operating ZeBridge

The reference for running ZeBridge: the CLI, the doctor (`--diagnose`), what needs a restart, suspended tables, troubleshooting, configuration and sizing, the NATS streams and buckets, the sweeper and the replication slots, and how the bridge works inside. Installing it: [DEPLOYMENT](DEPLOYMENT.md). What it is and how an app uses it: the [README](README.md).

## Table of Contents

- [The CLI](#the-cli)
- [Diagnose](#diagnose)
- [Upgrading a hub and a client library to a release](#upgrading-a-hub-and-a-client-library-to-a-release)
  - [The bridge](#the-bridge)
  - [A client library](#a-client-library)
- [Upgrading mutation receipts](#upgrading-mutation-receipts)
  - [Client requirements for indeterminate recovery](#client-requirements-for-indeterminate-recovery)
- [Turning on incarnation stamps](#turning-on-incarnation-stamps)
- [Restart rules](#restart-rules)
  - [Checking a table / database against the bridge's rules](#checking-a-table--database-against-the-bridges-rules)
- [Suspended tables](#suspended-tables)
- [Snapshots blocked by row-level security](#snapshots-blocked-by-row-level-security)
- [Troubleshooting](#troubleshooting)
- [Configuration](#configuration)
  - [Main Configuration](#main-configuration)
  - [Write limits, as a client sees them](#write-limits-as-a-client-sees-them)
- [Sizing the ring](#sizing-the-ring)
  - [Two things checked at startup, before a byte is allocated](#two-things-checked-at-startup-before-a-byte-is-allocated)
  - [What happens when a row does not fit](#what-happens-when-a-row-does-not-fit)
- [NATS streams and buckets](#nats-streams-and-buckets)
- [A power loss on the NATS machine](#a-power-loss-on-the-nats-machine)
- [Sweeper](#sweeper)
- [Slots](#slots)
- [One database per client](#one-database-per-client)
- [Architecture \& Internals](#architecture--internals)
  - [The main loop PG/ZB/NATS](#the-main-loop-pgzbnats)
  - [The NATS/Consumer loop](#the-natsconsumer-loop)
  - [Seeding](#seeding)
  - [Memory Management](#memory-management)
  - [Replication Slot Management](#replication-slot-management)
    - [When the slot is lost](#when-the-slot-is-lost)
  - [Reconnection Handling](#reconnection-handling)
  - [Catching up: the chain and the stream](#catching-up-the-chain-and-the-stream)
    - [What the producer builds](#what-the-producer-builds)
    - [The one rule](#the-one-rule)
    - [When the rule breaks](#when-the-rule-breaks)
- [Mutation admission cutover](#mutation-admission-cutover)
- [A supported deployment](#a-supported-deployment)
- [Hub checkpoints and recovery](#hub-checkpoints-and-recovery)

## The CLI

```txt
  --slot <NAME>     Replication slot (created if absent). No default —
                    required here or as BRIDGE_CDC_SLOT.
  --pub <NAME>      Postgres PUBLICATION to stream. No default —
                    required here or as BRIDGE_CDC_PUBLICATION.
  --port <PORT>     HTTP telemetry port (default: 27434)

  --gen-nkey      Mint the bridge<->NATS nkey pair (seed to stdout, once)
  --diagnose      Doctor, bridge stopped or running: report what it meets, write nothing

  --init-nats [dev|operator]  Generate the whole NATS stack, no nsc (--force overwrites)
      [--dir DIR]             …where the files live on their host (default ./zb-nats)
      [--port N]              …the client port (default 4222), also in NATS_URL
      [--http-port N]         …the monitoring port (default 8222)
      [--ws-port N]           …the WebSocket port (default 8080)
      [--js-domain NAME]      …for a JetStream reached across a leaf link (conf, grants, env)
  --init-nats --update        Re-sign the account after a grammar change, same keys
      [--dir DIR]             …the directory holding nats-server.conf (default ./zb-nats)
      [--store PATH]          …the offline seeds (default DIR/operator.store; - reads standard input)
      [--js-domain NAME]      …add a domain to a running stack that has none (a first leaf); enrolled devices keep working (see Adding a leaf node)
  --init-nats --check         Are the account's grants this bridge's? Exit 0 yes, 3 stale
      [--dir DIR]             (run --update after an upgrade), 1 unreadable. Needs no store

  --init-nats --rotate-client-key  Replace the client signing key (ZB_SIGNING_SEED leaked):
                              after a NATS reload, every client JWT the old key signed is
                              refused, and devices renew on their own. Then restart the
                              bridge. Takes --dir and --store like --update
  
  --init-sql      The init SQL for this database, on stdout (pipe it to psql). Reads
                  DATABASE_READER_URL, DATABASE_WRITER_URL, BRIDGE_CDC_PUBLICATION
  --mint-responder --name NAME [--tenant T]... [--store PATH] [--ttl-days D]
                  Creds for a responder service, on stdout, signed from operator.store
  --mint-archiver --name NAME [--tenant T] [--store PATH] [--ttl-days D]
                  Creds for one tenant's archiver: reads its readings, writes its manifests
  --mint-sensor --name NAME [--tenant T] [--store PATH] [--ttl-days D]
                  Creds for a sensor: publishes sensors.<T>.<NAME>.> only; its JWT is a
                  bearer token (over MQTT, the password). No --tenant: _default
  --mint-leaf --name NAME --tenant T [--tenant T]... [--mirror | --keeper] [--store PATH] [--ttl-days D]
                  Creds for a leaf node's remote, on stdout: what its clients may carry
                  NAME is the leaf id: it starts with lf- (grammar.json leaf_prefix), no other principal may
                  --ttl-days: both default to 3650 (ten years): replaced with a redeploy
                  --store - reads the store from standard input (a password manager's pipe):
                  the seeds never touch this host's disk
  --invite --principal NAME --tenant T [--expires '1 hour']
                  An enrollment invite; the code alone on stdout. Needs
                  INVITER_DATABASE_URL for the invocation: a login granted
                  zebridge_inviter (an app's backend), or the admin. --expires: a
                  PostgreSQL interval up to 30 days, default '1 day'
  --demo-invites --redirect URL [--tenant demo] [--expires '1 hour'] [--listen 127.0.0.1:27435]
                  A public demo's front door, its own process: GET /demo creates an
                  invite for a new principal (demo-<random>) and redirects to
                  URL?invite=<code>. INVITER_DATABASE_URL, a login granted zebridge_inviter
  --revoke <principal>  Revoke: mapping + unused invites, three-clock narration.
                  Needs ADMIN_DATABASE_URL for the invocation (never stored in env)
      [--conf PATH]           …and close the token now: with OPERATOR_SEED and
                              ZB_ACCOUNT_PUB, re-sign the account's revocations
                              into this nats-server.conf (then reload the server)
      [--purge]               …and ask its devices to delete their local replica
                              and identity: at once if connected, when they renew
                              otherwise. Best-effort: offline for good keeps its data

  --revoke --key U… --conf PATH  Revoke one user key: a minted identity (the `user key`
                  a mint printed) or leaked creds. OPERATOR_SEED and ZB_ACCOUNT_PUB; the
                  account's revocations only grow. With ADMIN_DATABASE_URL, an enrolled
                  device's key is also marked in PostgreSQL, so /renew refuses it. With
                  SYS_SEED and NATS_URL (every member), sent to every server of a cluster
  --view-slots    Every replication slot on the server: active, pid, LSNs, retained WAL
  --view-slot <slot>  The same for one slot
  --drop-slot <slot>  Drop an INACTIVE slot (frees its retained WAL). Needs
                  ADMIN_DATABASE_URL for the invocation, never stored in env

  --help, -h        Show this help message
```

For the first setup (`--init-nats`, `--init-sql`), see [Host setup on VPS or bare-metal](DEPLOYMENT.md#host-setup-on-vps-or-bare-metal), steps [2](DEPLOYMENT.md#2-generate-the-configuration) and [3](DEPLOYMENT.md#3-prepare-postgresql).

For the check before a start (`--diagnose`), see [Diagnose](#diagnose).

For slot management, see [Replication slot management](#replication-slot-management)

For identity management, see [AUTHENTICATION.md](AUTHENTICATION.md) and its [Revoke](AUTHENTICATION.md#revoke).

[⬆️](#table-of-contents)

---

## Diagnose

One command, whether the bridge is running or not: `bridge --diagnose`. It reads PostgreSQL, NATS and the bridge's own HTTP port, and changes nothing. Load the same files as the bridge it checks; the publication and the slot have no default:

```sh
set -a; . zb-nats/.env.nats; . ./.env.bridge; set +a
bridge --diagnose            # or: bridge --diagnose --pub my_pub --slot my_slot
```

What it checks, in order:

- **The configuration**, as the boot would decide it: the init SQL applied, the publication, each table's verdict (primary key, writable or not, tenant scoping), whether the stored rows fit `BASE_BUF` and the smallest value that would, whether the buffer would shrink since the last boot, cascades against tombstones, the CDC window against the chain's cadence.
- **The identifiers**, in bytes ([CLAUDE.md](CLAUDE.md#walls)): the subject prefix against the subject buffer, each tenant-scoped table's name, and every tenant value already stored in a tenant-scoped table (a full scan, bounded to 120 s each): the ones that cannot be subject tokens (empty, over the tenant limit, a `.`, `*`, `>`, space or control character) and the NULLs, with a sample and the recovery. With the bridge running, what it has dropped since it started (`GET /dropped`).
- **The catalogue**: `zebridge_check_all()`, every catalogued table against its own catalogue row; tenant-scoped tables whose writes nothing bounds; tenants the sweeper cannot reach; bridge instances with an empty publication, or disagreeing on the row budget.
- **The slots**: an invalidated slot, an inactive one holding WAL, and this bridge's own.
- **The bridge**: if it answers on its port, whether it is connected to NATS, its suspended tables, its reconnects. If not, the checks that need a running bridge are skipped, and said to be.
- **NATS**: reachable with these credentials; every stream and bucket (with the bridge stopped, a missing one is a note: the bridge creates them at boot); the MUTATIONS backlog cap (aggregate per principal under admission; per route in legacy mode) and the VERDICTS policy (discard old). The bridge never edits those two streams, so a wrong one is a finding to fix by hand, not something it repairs.
- **What a fresh client finds**, with the bridge running: a schema for every table, a tenant entry for every principal, and for every tenant and table a chain whose full object exists.

It ends with `🩺 DIAGNOSE: all clear` (exit 0) or the number of findings (exit 1).

More in [Verify the wiring](DEPLOYMENT.md#7-verify-the-wiring).

[⬆️](#table-of-contents)

---

## Upgrading a hub and a client library to a release

Rehearsed on 2026-10-30 (0.2.7 to 0.2.8, a package-installed hub on a VPS). Rehearse every release on a scratch hub first; the receipt-specific rules are in [Upgrading mutation receipts](#upgrading-mutation-receipts).

**Order.** Clients may go before servers: a 0.2.8 client enrolled in, seeded from and followed a 0.2.7 hub, in both directions. A server never goes before the SQL that its release needs.

### The bridge

1. **Get the release and check it.** `gh release download v<V> -D dist/<V>`, then `shasum -a 256 -c SHA256SUMS`. Keep the previous `.deb`: a binary rollback is not a database rollback, because step 5 changes the schema.
2. **Check you are on the right database.** Compare `SELECT system_identifier FROM pg_control_system()` for the database your env file points to with the one the server uses (`sudo -u zebridge … psql` on the server, or the bridge's own settings). Two env files for two hubs is easy to confuse, and a wrong one receives your invites, DDL and test tables (it happened).
3. **Render the new init SQL with the NEW bridge**, for the target's reader and writer URLs and publication: `umask 077; bridge --init-sql > zebridge-upgrade.sql`. It carries role passwords: keep it private and delete it. Read it: nothing should `DROP TABLE` or `TRUNCATE`; the `DELETE FROM` lines are inside function bodies.
4. **Stop the writers in order**: `zebridge-admission`, then `zebridge` (it drains), then `zebridge-sweeper`. NATS stays up. Clients keep unacknowledged writes in their outboxes.
5. **Apply the SQL as the administrator, in one transaction**: `psql "$ADMIN_DATABASE_URL" -X -v ON_ERROR_STOP=1 --single-transaction -f zebridge-upgrade.sql`. On an error nothing is applied; start the old services again.
6. **Check the database**: `to_regprocedure('zebridge_gc_floor_acquire()')` is not null, `zebridge_private.receipt_policy.completion_guard` is true, `zebridge_gc_watermark` has one row.
7. **Install and start.** `sudo apt-get install ./zebridge_<V>_amd64.deb`. The package has no maintainer scripts, so nothing restarts: start `zebridge-admission` (wait for `mutation admission ready` in its journal), then `zebridge`, then `zebridge-sweeper`.
8. **Verify.** `curl 127.0.0.1:27434/status` (`slot_active` can read false for the first 30 s), the journal for warnings, and the doctor, **by its full path and with the server's environment loaded in the same shell**: `sudo sh -c 'set -a; . /etc/zebridge/.env.nats; . /etc/zebridge/.env.bridge; set +a; /usr/bin/bridge --pub <PUB> --slot <SLOT> --diagnose'`. Two traps: as root a bare `bridge` is iproute2's `/sbin/bridge` and answers `Option "-pub" is unknown`; and the doctor must run as root or as the service's user, because `/etc/zebridge/creds/bridge.creds` belongs to that user (mode 0600). Run as the login user with the right `NATS_URL` and `NATS_CREDS`, it stops with `AccessDenied` (older builds worded it `NATS refused … this environment carries no NATS credentials`, which was wrong twice): that is the operating system refusing to open the file, NATS was never asked. The same inline settings pass under `sudo VAR=… /usr/bin/bridge …`. Also, `sudo` starts a clean environment, so `VAR=… sudo bridge …` loses the variables.
9. **Smoke one client against it** ([smoke/README.md](smoke/README.md), "One client against a real server"). The live row must be inserted within 300 s of the client's `ready:` line, so script it rather than racing it. The bridge's HTTP side (`/enroll`) listens on `127.0.0.1:27434` only: reach it through `ssh -N -L <free port>:127.0.0.1:27434 <server>`.

What you may see on the first start after an upgrade: chains swept and rebuilt (`the chain … was built under incarnation 0, the table is at 1 — sweeping`) and clients re-seeding from `g1`; and one internal table (`zebridge_leaf_scopes`) refused and suspended, an `error` line that repeats and is harmless (seen with 0.2.8; fixed on `main` after it, PR #38). Not exercised: a rollback.

### A client library

1. **One version.** Every package carries the release's number: `scripts/version.py set <V>` then `scripts/version.py check <V>`. `set` writes file by file and stops at the first entry whose pattern no longer matches (it did when a README lost its install line): fix `PLACES` and run it again, it is idempotent.
2. **Keep the replica and the identity.** Upgrade the package, not the data: do not wipe the replica file or `<db>.identity` to upgrade. (The 0.2.8 rehearsal used fresh replicas: opening an older replica file with a newer library was not exercised there.)
3. **One process per replica.** The new client takes a lock on `<replica>.lock` and a second owner gets `ReplicaAlreadyInUse`: stop the old process before the new one starts, in tests as well.
4. **Native hosts rebuild libzb for each target** and check the C ABI: `zb_abi_version()` against the version your host was written for; `scripts/scenarios/run.py offline -k abi` fails until `abi.json` and `capi.zig` agree.
5. **Verify with the smoke client** of the release (`smoke/run.sh <V>` for the published packages; the phones by hand, [smoke/README.md](smoke/README.md)).
6. **Refresh the Flutter example's lock** once `zebridge <V>` is on pub.dev: `version.py` moves `examples/10-airports/flutter/pubspec.yaml`, but the lock holds the hosted package's `sha256`, which exists only after the publish. Set the gitignored `pubspec_overrides.yaml` aside (it points the app at the local `zb-dart`, and `pub get` would write that path into the lock), run `flutter pub get`, put the overrides back, and commit `pubspec.lock` (`zebridge` hosted at `<V>`, no `path:`):

   ```sh
   cd examples/10-airports/flutter
   mv pubspec_overrides.yaml /tmp/airports_overrides.yaml && flutter pub get && mv /tmp/airports_overrides.yaml pubspec_overrides.yaml
   ```
7. **Redeploy what bundles a client.** Publishing a package never updates an app that already holds an older one: each runs its old copy until it is rebuilt and deployed. Today that is the depot page (`examples/14-depot/web`: `VITE_ZB_BRIDGE_URL=https://bridge.zebridge.eu pnpm build`, then upload `dist` to the `depot-zebridge` Pages project), the readings responder on the hub (`/opt/zebridge-readings`: `pip install zebridge==<V>` in its venv; `upgrade.yml` copies its scripts and `zb_archiver` from the tree it runs from, installs them and restarts `zebridge-readings`), and the phone apps (rebuilt by hand). A new app that bundles a client joins this list.

[⬆️](#table-of-contents)

## Upgrading mutation receipts

**Apply the new bridge's init SQL before replacing or starting the running bridge.** This includes the ordered-receipt, park/release, credit-delivery and sweep-election functions and their writer grants. An older init SQL makes the new binary fail startup with `ReceiptsNotInstalled`; render and apply init SQL from that exact binary before restarting workers. Receipt storage and its writer functions are part of the database contract; deploying only a new binary or container image is not a complete upgrade. The bridge checks the receipt schema, writer privileges and completion-guard setting before starting any mutation lane. This applies to Ansible and Docker deployments alike.

1. Stage the candidate binary or image separately from the running one and preserve a verified [hub checkpoint](#hub-checkpoints-and-recovery), including `zebridge_private` and its receipt policy. Pause mutation admission, drain accepted writes with the old workers, and stop the old bridge workers before changing their receipt functions. Clients retain unacknowledged writes in their outboxes.
2. Render the init SQL with the candidate binary, using the target deployment's existing reader/writer URLs and publication. Review it and apply it as the database administrator, with errors stopping the migration. The rendered file contains role passwords; create it with restrictive permissions.

   ```sh
   set -a; . ./.env.admin; . ./.env.bridge; set +a
   umask 077
   /path/to/new/bridge --init-sql > zebridge-upgrade.sql
   psql "$ADMIN_DATABASE_URL" -X -v ON_ERROR_STOP=1 --single-transaction -f zebridge-upgrade.sql
   ```

3. Ensure the receipt completion guard is enabled. Normal builds and fresh SQL installs enable it by default. Reapplying init SQL preserves the existing guard setting, retention and minimum accepted timestamp. If the guard is disabled or the policy predates the guard column, enable it as administrator after the init SQL succeeds and the old workers have been drained and stopped: `UPDATE zebridge_private.receipt_policy SET completion_guard = true WHERE singleton;`. Enablement is one-way: the database refuses to turn the guard off, and a bridge whose build disagrees with the policy refuses to start.
4. Upgrade and start the bridge workers, then resume mutation admission after startup succeeds. Startup maintenance creates the required monthly partitions and the legacy partition before the first receipt lookup; installation itself creates no partitions. Existing receipts and the monotonic minimum accepted timestamp must survive the upgrade. Do not clear them or recreate the policy to make a startup check pass.
5. Verify an actual client write commits, echoes and clears its outbox, and check receipt maintenance and worker logs. A binary rollback alone is not a database rollback: retain a compatible schema/build combination and use the checkpoint recovery procedure if restoration is required.

### Client requirements for indeterminate recovery

**Minimum compatible client release: not yet assigned.** Clients from the `v0.2.6` tag do not provide durable `indeterminate` recovery. Until a compatible release is numbered, use a validated candidate build of libzb or zb-client-ts implementing [PROTOCOL §7.4c](PROTOCOL.md#74c-reconciling-an-indeterminate-write) before relying on automatic recovery from expired or reused message IDs. The package version and C ABI alone do not certify this capability.

If a replica settled an uncertain write without a durable reconciliation marker, perform an authoritative full resync; upgrading the client cannot reconstruct that marker. On-demand and unfollowed tables remain unresolved until configured with an authoritative recovery path.

[⬆️](#table-of-contents)

---

## Turning on incarnation stamps

A table dropped and re-created under its name is another table, and a write queued against the old one must not land on the new one ([PROTOCOL §7.8](PROTOCOL.md#78-a-write-belongs-to-its-table-incarnation)). Every bridge with this release checks a write that carries an `incarnation` stamp. Clients stamp only when a table's descriptor carries `incarnation`, and descriptors carry it only when the database switch is on. It is off by default.

**A bridge older than the check would apply a stamped write unchecked.** So the order is:

1. Apply this release's init SQL (it creates the switch, `zebridge_private.write_policy`, and the check's function, `zebridge_private.lock_incarnations`), as in [Upgrading mutation receipts](#upgrading-mutation-receipts).
2. Upgrade every bridge that consumes writes on the database, every lane and every instance. A bridge whose writer may not run the check refuses to start (`ReceiptsNotInstalled`).
3. Only then turn the switch on, as the administrator:

   ```sql
   UPDATE zebridge_private.write_policy SET incarnation_stamps = true WHERE singleton;
   ```

A running bridge reads the switch at boot and again at every catalogue reload, so do not change it before step 2 is complete, even with the bridges still running. Each bridge logs its value at boot: `incarnation stamps: advertised` or `not advertised`. A table's descriptor then carries its incarnation (`nats kv get schemas <table>`), and clients stamp their next edits; writes already queued without a stamp are checked as before.

**Turning it off** (`incarnation_stamps = false`) makes descriptors drop the key at the next catalogue reload or restart. Clients then send unstamped writes; stamped writes already queued are still checked.

**When writes are refused `IncarnationUnknown`.** With the switch on, a descriptor says `"incarnation": null` and `"writable": false` when the bridge cannot state a table's identity, and clients refuse new edits on it. Check `SELECT * FROM zebridge_incarnations WHERE tbl = '<table>'` (a row with an incarnation of 1 or more), and that the reader and writer roles may run `public.zebridge_incarnation_stamps()`. Once fixed, the next catalogue reload republishes the descriptor.

[⬆️](#table-of-contents)

---

## Restart rules

One rule covers almost everything:

> **The catalogue governs it → a migration. Data governs it → live. Neither restarts the bridge:** `zebridge_catalogue` rides the publication, so its rows reach the bridge through the WAL like DDL and it reloads its routing on the spot.

| change | what's needed |
| --- | --- |
| ✚ new table <br> (public or tenant-scoped) | ❗️ `zebridge_enable(...)` migration, <br> **no restart** — the bridge sees the catalogue row in the WAL, reloads its rules, reconciles CDC_PUBLIC's subjects, lifts the table's refusal and publishes its schema; the sweeper reaps its tombstones from its next pass. No env edit, no stream edit by hand. |
| changed _rule_ on an existing table (version / tombstone / tiebreak / tenant column, `register_cols`) | ❗️re-run `zebridge_enable`, <br> **no restart** — same path (the write path re-reads the catalogue on the same signal; the sweeper reads it at the start of every pass) |
| ✚ new tenant | **nothing** — a tenant is born with its first mapping (an invite redeemed, or an INSERT into `zebridge_user_tenants`): the bridge creates `CDC_<tenant>` on the spot, the producer its `gen-<tenant>` store on the first row, and the JWT's `tenant` tag carries the grants (the role's template, no server change). Rows written for a tenant before its first mapping are not published (no stream takes them yet, and the log says so once); creating the tenant's stream also starts its first chains at once, so its first device seeds them within seconds |
| ✚ new user on an existing tenant | **nothing** — an invite (or an INSERT into `zebridge_user_tenants`); the JWT carries the tenant tag |
| generations on/off, tenant growth, invites, enrollment | **nothing** — the producer and the mint read the database per tick/request |
| `DROP TABLE` | nothing for the bridge — the DDL trigger tombstones the schema and reaps the guard |
| `ADD` / `RENAME` / `DROP COLUMN`, an index, a foreign key | **nothing** — the DDL trigger publishes the new descriptor, every replica applies it live, rows kept ([MIGRATIONS.md](MIGRATIONS.md)) |
| a column filled by an expression default (`DEFAULT now()`) | `SELECT zebridge_reseed('t')`, **no restart** — the catalogue's `seed_epoch` rides the WAL; the producer builds a full, every replica re-seeds |
| primary key re-typed or re-shaped, a column's type changed | **nothing** — the DDL trigger bumps the seed epoch itself (foreign-key closure included). After a key change only, re-run `zebridge_enable` for the table, since the old key took the replica identity with it |
| `CREATE EXTENSION postgis` (or `vector`) while the bridge runs | **nothing** for a table created afterwards with such a column: the bridge reads the extension's types again when it meets an unknown one. A column of that type **added to a table already published**: the table is suspended (`unsupported_column_type`) until a **bridge restart**, which reads the types; the rows written meanwhile reach every replica through the re-seed |
| a migration grows a table past `MAX_COLUMNS` | the table is **suspended** (`too_many_columns`), the bridge stays up; **restart** to re-detect (or set `MAX_COLUMNS`) — the boot sees the suspension it inherited and re-seeds the table, so the rows written meanwhile reach every replica |
| | |
| change `BASE_BUF` / `RING_BUFFER_COUNT` <br> / other bridge env | **bridge restart needed** (the bridge re-registers its row-width budget and re-bakes the guards at boot). A table's descriptor rides the event buffer too, about 150 bytes per column: `2^BASE_BUF` bounds how wide a table can be described |
| change `MAX_COLUMNS` | **bridge restart needed** |

What makes this safe is that `zebridge_enable()` is the gate: its own preflight (the tombstone gate, the tenant column's existence, the width guard, the publication check) returns `preflight ERROR` rows and writes **no catalogue row** for a table that fails.
The running bridge never sees a rule it should refuse. What it does see it treats the way boot does — a table it cannot route (or that lost its row) is refused on the spot and its clients get a suspension, never a bare subject that blocks the publisher.
`zebridge_enable()` prints the bridge side as its `T3 bridge` step and the NATS side as `T4 nats`: both say there is nothing to do, since a new table needs no grant.

**Reserved names: do not call your tables `zebridge_*`.** Every table whose name starts with `zebridge_` (and every table in the schema `zebridge_private`) belongs to the bridge: its catalogue, invites, key roster, GC floor and receipts. The bridge refuses every client write to such a table, whatever its grants, and treats it as its own. `zebridge_enable()` therefore refuses a user table with that prefix, with `the zebridge_ prefix is reserved for the bridge's own tables`, dry run or not, and `zebridge_grant_edge_writes()` refuses it too. It is the same kind of rule as the `lf-` prefix for leaf principals, which `zebridge_invite()` refuses for anyone else. A convention is only as strong as its door: a table you create and add to the publication by hand, without `zebridge_enable()`, is not stopped at creation, it just stays unwritable from the edge and is never a table clients can use. Rename it.

### Checking a table / database against the bridge's rules

After a migration, before (or without) a bridge, ask the database itself — the same
questions the bridge's preflight asks, from the same source of truth:

```sql
SELECT * FROM zebridge_check('orders', 'writable');
SELECT * FROM zebridge_check('orders', 'writable', 'updated_at', 'deleted_at', 'last_writer', 'tenant_id');
SELECT * FROM zebridge_check_all() WHERE status = 'ERROR';   -- an empty result is a clean bill
```

`intent` is what you _mean_ the table to be; the check compares it with the grants (who holds INSERT+UPDATE) and with the catalogue row.
Naming the columns makes it a pre-migration check: a declared name that disagrees with the catalogue is a finding, and a table with no row yet is checked against the names you gave.

`zebridge_check_all()` checks every catalogued table against its own catalogue row: the intent you already wrote with `zebridge_enable(...)` in your migration, including an accepted `allow_physical_deletes` (a WARNING, not an ERROR). A catalogue row whose table is gone is a NOTE: the row is kept on purpose, so a table re-created under the same name syncs again with the same rules. The doctor lists those tables once, and skips their schema and chain checks.

Each row's `status` is `ok`, `NOTE`, `WARNING` or `ERROR`; only `ERROR` blocks the table.

`bridge --diagnose` runs it too, along with the slots, NATS and, with the bridge running, what a fresh client finds.

[⬆️](#table-of-contents)

---

## Suspended tables

A table that breaks a rule is **suspended**, not the bridge: its events are dropped and counted, its clients receive a suspension notice instead of a schema, and everything else keeps flowing.

`bridge_refused_tables` on `/metrics` says how many, the log says which and why, and `SELECT * FROM zebridge_suspensions` lists them.

| reason | what happened | how it lifts |
| --- | --- | --- |
| `no_primary_key` | the table has no primary key | add one; the DDL trigger lifts it live |
| `no_cdc_subject` | the table is published but has no catalogue row | `zebridge_enable(...)`; lifts live |
| `no_tenant_column` | the catalogue names a tenant column the table lacks | add the column or fix the catalogue row |
| `tenant_not_in_replica_identity` | a DELETE could not be routed to its tenant | a unique index on `(tenant, pk)` and `REPLICA IDENTITY USING INDEX` on it; `zebridge_enable` does this |
| `unsupported_column_type` | a column's type cannot be decoded | change or drop the column; the migration lifts it live. A PostGIS or pgvector column added to an already published table, on a bridge that started before the extension existed: restart the bridge |
| `row_too_large` | a row exceeded the event buffer | lifts at the first write that fits after a 30 s cooldown; a restart re-measures the widest row and keeps the suspension while it still exceeds `BASE_BUF` |
| `too_many_columns` | a migration grew the table past `MAX_COLUMNS` | drop columns (lifts live), or restart: the boot re-detects |
| `schema_too_large` | the table's schema descriptor is wider than the event buffer, so clients cannot be told its shape | restart with the `BASE_BUF` the bridge names (the boot lists every such table and the setting that fits them all), or a DDL that narrows the table lifts it live |

Rows written while a table was suspended never reached any replica. A lift after such drops, live or across a restart, bumps the table's seed epoch, so every replica re-seeds from a fresh full. Nothing to do by hand.

[⬆️](#table-of-contents)

---

## Snapshots blocked by row-level security

A chain object (full, delta, checkpoint) is a `SELECT` run by the reader role with `zb.tenant` set, so the reader's row-level-security policies decide which rows it holds. A policy that hides rows leaves a well-formed object that reads exactly like one for a small or empty table, and every client that seeds from it ends up with fewer rows than PostgreSQL has. CDC does not notice: logical decoding has no query, so the live feed keeps carrying the rows the snapshot dropped.

Before a pair (table, tenant) builds, the generation producer checks the reader's policy configuration for the table, inside the snapshot, and again on a fresh statement before it publishes. It reads the catalog: row security on or off, whether the reader bypasses it or owns the table, and every policy that applies to the reader for `SELECT`. It certifies only what it can prove complete, and says one of three things:

| verdict | meaning | examples |
| --- | --- | --- |
| `safe` | nothing the bridge ships can be hidden | row security off; the reader owns the table without `FORCE`; the bridge's own tenant policy (`zebridge_scope_reads_by_tenant`) or `USING (true)`, with no restrictive policy beside it |
| `hidden` | the configuration provably hides rows | row security on and no policy for the reader; the only applicable policies are `USING (false)`; a restrictive `USING (false)` |
| `unverifiable` | something applies that the bridge does not recognise, and it can hide any subset of rows | a restrictive policy beside the bridge's own; hand-written permissive policies with none of them the bridge's predicate or `true` (an extra permissive policy beside a recognised one only adds rows, so it is fine); a tenant policy on another column or for another open tenant |

A pair that is not `safe` is **blocked**: nothing new is published for it, the previous chain stays exactly as it was, and the other pairs keep building. Every artifact kind is gated, not only the fulls: a delta read through the same policy is missing the same rows, and a chain that moves forward without them cannot be repaired by a later one. The guard checks again at every cadence, so fixing the policy is enough: the next build publishes by itself, with the changes made while it was blocked, and the log says `the reader's read policies verify again`.

Where it shows:

- the log: `publication BLOCKED (hidden|unverifiable): …`, once when a pair blocks or its reason changes, naming the policy;
- `/metrics`: `bridge_snapshot_rls_blocked_pairs` (how many), `bridge_snapshot_rls_blocks_total`, and `bridge_snapshot_rls_blocked{table,tenant,verdict}` (1 while blocked, 0 after the recovery in this process);
- `bridge --diagnose`: the read policies of every catalogued table, as the reader, before the bridge starts.

A tenant-scoped table also gets a second, weaker check on each full: the same explicit tenant and tombstone filters counted with `zb.tenant` set and cleared. It catches a policy that reacts to the setting. Equal counts prove nothing, since a restrictive policy hides the same rows both ways; the classification above is the guarantee.

An empty table is not a blocked one: with a valid configuration a table (or a tenant) with no live rows publishes an empty full.

To repair, give the reader a policy the bridge recognises. For a tenant table, `SELECT zebridge_scope_reads_by_tenant('public.<table>', '<tenant column>')` recreates the bridge's own; remove or rewrite the extra policy that `--diagnose` names. If a hand-written policy is deliberate and complete, make it the bridge's predicate or add it as a permissive policy beside it; the bridge will not certify a restrictive one.

[⬆️](#table-of-contents)

---

## Troubleshooting

Start from what you see. Each row names the check and the rule behind it.

To be told rather than to look: [`telemetry/alerts.yml`](telemetry/alerts.yml) holds alert rules on the bridge's metrics (Prometheus format, for Prometheus, Grafana Cloud or vmalert), each with its first fix; `promtool test rules telemetry/alerts.test.yml` tests them. A crash restarts too fast for a metric to notice: [`telemetry/log-alerts.yml`](telemetry/log-alerts.yml) alerts on the logs instead (Loki ruler, loaded with `lokitool`): a panic, a segfault, an error returned from `main`, or systemd's line for a unit killed by a signal, the OOM killer or a stop timeout, for the bridge's units and nats-server. The trace stays in Loki after the restart. `bash telemetry/log-alerts.test.sh` tests them against a local Loki.

| you see | check | usually |
| --- | --- | --- |
| the bridge exits with `pgoutput decode failed` and stops at the same WAL position on every start | the log line: message tag, size, WAL position, slot, last acknowledged LSN; `pg_replication_slots` for the slot's retained WAL | the bridge stopped before confirming the undecodable change. Preserve the slot and monitor retained WAL and free disk space while deploying a corrected bridge. Resume on the same slot. Advancing or dropping it can discard the changes needed for replay |
| bridge refuses startup with `ReceiptsNotInstalled` after a binary upgrade | apply that binary's `--init-sql`, including private ordered/park functions and writer grants | a binary-only upgrade is incomplete; do not disable the receipt guard |
| bridge refuses startup with `WriterBypassesRls`; the lines above name the writer role and, per table, the reason | `SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = '<writer>'`; the table's owner and `relrowsecurity`/`relforcerowsecurity` in `pg_class`; `bridge --diagnose` | the writer is a superuser or has `BYPASSRLS`, owns a writable tenant-scoped table that is not `FORCE ROW LEVEL SECURITY`, or the table's row-level security is disabled: each lets a client's write reach another tenant's rows. Apply the fix the log line gives (`ALTER ROLE … NOBYPASSRLS`, `ALTER TABLE … OWNER TO` the administrator, `zebridge_enable` again). Do not work around it ([SECURITY 1.1](SECURITY.md#11-postgresql-four-roles-and-why-they-are-separate)) |
| a table's clients stop receiving new generations, or hold fewer rows than PostgreSQL | `bridge_snapshot_rls_blocked_pairs`; the log line `publication BLOCKED`; `bridge --diagnose` | the reader's row-level-security policies may hide rows: see [Snapshots blocked by row-level security](#snapshots-blocked-by-row-level-security) |
| a table is missing on every client | `SELECT * FROM zebridge_suspensions`; the log line naming the table | suspended: see [Suspended tables](#suspended-tables). Or never enabled: `zebridge_enable` |
| replicas still hold rows a `TRUNCATE` removed | the bridge's log, `TRUNCATE — seed epoch bumped` | none needed: the bridge asks for the re-seed itself, and every replica reloads the table and those that reference it. If the log says it was refused, or the bridge is older than 0.3.15, run `SELECT zebridge_reseed('t')` |
| rows are missing on every client | `bridge_refused_events_dropped_total` on `/metrics`; the table's `seed_epoch` in `zebridge_catalogue` | the table was suspended for a while; the lift re-seeds. If the epoch did not move, `zebridge_reseed('t')` |
| rows are missing on one client | `bridge_fleet_client_lag_events` for that client; its own log for `held`, `predates`, `waiting for the producer's full` | it is behind, or waiting for the next full after a re-seed; both resolve by themselves |
| a client back from a pause says `chain predates the stream` | `bridge_cdc_window_seconds` for its stream against 2 × cadence; `bridge_cdc_window_short` | the stream's window is shorter than the chain's reach: raise `CDC_MAX_AGE_SECONDS`, or a byte/message valve is ending the window first; the producer cuts a fresh generation at its next tick and the client seeds from it by itself |
| a connected client logs `pruned under the live consumer` | the same two metrics; the client's poll or read cadence | it stopped reading for longer than the stream's window (a backgrounded app, a throttled tab): it re-seeds on its own; if it happens to clients that read continuously, the window is too short |
| the bridge logs `fell off … during the build`, then `three builds in a row` | `bridge_cdc_window_seconds`; the build time on the generation's log line | the stream prunes faster than this table builds: a size valve under a burst, or an age under a build; raise the valve or the age, or lower the table's row width |
| sensor readings are not reaching the archive | `bridge_archive_lag_messages` growing while `bridge_archive_present` is 1 | the tenant's archiver is stopped or stuck, often because the S3 store refuses its writes; readings wait in `READINGS_<tenant>` until `READINGS_MAX_AGE_SECONDS`, so restart it before then. Its exit code says why it stopped: 2 the stream keeps readings too briefly, 3 another archiver runs for this tenant, 4 readings were lost from the stream |
| `bridge_cdc_window_short` is 1 while `CDC_MAX_AGE_SECONDS` looks fine | `bridge_cdc_stream_bytes` and `bridge_cdc_stream_messages` against the two caps | a cap, not the age, is ending the window |
| old rows hold NULL in a new column, PostgreSQL does not | the column's default in PostgreSQL | an expression default; `zebridge_reseed('t')` |
| a client still shows the old shape after a migration | `nats kv get schemas <table>`; the client's log for `SCHEMA` | the descriptor did not publish (a suspension), or the client failed the ALTER and logged why |
| a write is rejected with `stale` | its outcome in `onVerdict` or the poll report: `rebased` or `lost` | last-writer-wins on the version; the client resends an edit whose columns the winner did not touch, and drops one on a contested column, by design |
| a write gets no PubAck and times out, only through mutation admission | the admission process's log: `mutation admission refused N request(s): InvalidReplyInbox N …`, once a second at most, with the principal and the inbox prefix it used; the client's own log for `permissions violation for subscription to "_inbox.…"` | the publisher's reply inbox is not `_INBOX.<principal>.…`. Admission refuses it, and does not answer on a subject the caller chose (it could point the answer at another principal's inbox), so the publisher sees only the timeout. libzb and the TypeScript client set the prefix themselves; any other NATS integration must: `inboxPrefix: '_INBOX.<principal>'` (nats.js), `inbox_prefix=b'_INBOX.<principal>'` (nats-py), and the same for a CLI or another language's client. The other reasons on that line (`MissingMessageId`, `InvalidMessageId`, `MessageTooLarge`, `BadRoute`) are counted the same way. These are counters in the admission process's log, not exported metrics (that process serves no `/metrics`); grep the line |
| a write is rejected with `row_deleted` | the tombstone on the row | the row was deleted; the client's optimistic copy is reverted |
| writes never get a verdict | the client's outbox count; `nats consumer info MUTATIONS <principal>` | the client is offline, or the principal's grant does not cover `mutation.<principal>.>` |
| the client waits 90 s at connect | the client's log for `no generation chain yet` | a followed table with no chain: enable it, or remove a stale key from the `schemas` bucket |
| the bridge refuses to start | its first error line | a held slot, a missing `DATABASE_READER_URL`, a publication that does not exist; see [Restart rules](#restart-rules) |
| `bridge_wal_confirmed_lag_bytes` keeps rising | `bridge_queue_usage_percent`, `bridge_connected` | NATS is not draining, or the bridge lost PostgreSQL; see [OBSERVABILITY_TELEMETRY.md](OBSERVABILITY_TELEMETRY.md) |
| retained WAL grows for a slot nobody reads | `bridge_replication_slot_active` | an abandoned instance: `SELECT pg_drop_replication_slot('<slot>')` |

[⬆️](#table-of-contents)

---

## Configuration

All configuration constants are centralized in `src/config.zig` and `grammar.json`. Per-table replication rules (tenant column, LWW columns, tombstone) live in `zebridge_catalogue`.

### Main Configuration

ZeBridge operates with a **fixed-size buffer** for the changes egress (PG-WAL →  bridge → NATS), and can parallelize mutations ingestion (client → NATS → bridge → PG).

**1. Change Data Capture**: because the engine uses a pre-allocated ring buffer with zero allocation on the hot path, the primary runtime configuration for the CDC propagation from Postgres into NATS is by setting `BASE_BUF` (an integer between 10 and 20) and `RING_BUFFER_COUNT` (an integer between 1024 and 1M+). `MAX_COLUMNS` is detected at boot from the widest published table.
The defaults, `BASE_BUF=12` (4 KB per row) and `RING_BUFFER_COUNT=32768`, use about 150 MB.

Depending on the change volume, the schema sizes of your published tables, and if you have lengthy cascading transactions, the total buffer allocation can be configured anywhere from 16 MB to 6+ GB.

❗️ Read [Sizing the ring](#sizing-the-ring) below.

Changing `BASE_BUF`, `RING_BUFFER_COUNT` or `MAX_COLUMNS` needs a restart: see [Restart rules](#restart-rules).

**2. Mutations**: On the other side, for inserting client mutations into Postgres via NATS, `ZB_INGRESS_LANES` (1 to 8, default 8) sets how many writes are applied in parallel: one lane applies about 8,500 writes/s on a Mac and each lane adds a writer connection. On a 16-core Linux server with PostgreSQL on the same machine and 400 devices writing, one lane reached 3,300 writes/s, four 12,400 and eight 17,200. At a few hundred writes/s one lane is enough there: lower it on a small database, where each lane holds a connection.
At boot the bridge checks the writer role's connection limit, and PostgreSQL's `max_connections`, against it.

### Write limits, as a client sees them

 writes per client are limited in backlog, on by default (`MUTATION_BACKLOG_PER_PRINCIPAL`, 5,000 queued writes: past it, that client's new writes are refused, and nothing already queued is evicted), and optionally in rate (`MUTATION_RATE_PER_PRINCIPAL`, off by default: over the rate, writes are delayed, not dropped). A delayed write changes nothing for `mutate()`, which returns at once: the client has already sent it, it waits in JetStream, and `pending()` counts it until its verdict comes back. The backlog limit refuses at the NATS publish, before the bridge: there is no verdict, the write stays in the device's outbox, and the library sends it again until the backlog has room. The backlog limit is set when the bridge first creates the MUTATIONS stream: change it on a fresh deployment, or edit the stream with `nats stream edit`.

The bridge's consumer `bridge_mutations_worker` holds at most 2,048 delivered, unacknowledged writes (`max_ack_pending`). It is created with that limit; a consumer left at the server's old default of 1,000 is raised in place at boot (`raising it to 2048 in place` in the log), keeping its delivery state. Any other value is treated as an operator's choice and not overwritten: the bridge refuses to start (exit code 1) and its log names the value and the `nats consumer edit` command that sets 2,048. So does an update the bridge's account may not make (`$JS.API.CONSUMER.CREATE.MUTATIONS.>` must be granted).

An ordered write whose predecessor has not been applied yet is parked in PostgreSQL (`bridge_ingress_parked_total` on `/metrics`) and released once the predecessor is settled. Every lane releases the parked writes of its own share of the principals, half a second at a time. A released write's verdict is then published from its receipt by the lane that holds that share (the sweeper, below), not by the lane that applied it: `bridge_ingress_credit_verdicts_total{path}` counts these verdicts. `path` says where the write was released, not who published: `sweep` is the sweeper's replay of parked writes, `lane` an ordinary batch (a parked write redelivered after its acknowledgement was lost, meeting its committed predecessor). The sweeper publishes the verdict in both cases. A bridge that stops after JetStream stored such a verdict but before PostgreSQL recorded its delivery may publish it again after the restart.

**3. Chain, sweeper and stream retention**:

| variable | default | what it sets |
| --- | --- | --- |
| `GENERATIONS_ENABLED` | off (`1` in the generated env file of `--init-nats`) | turns the snapshot producer on. Without it no chain is built, and a new client cannot seed |
| `GENERATION_CADENCE_SECONDS` | 600 | how often the producer cuts a generation |
| `GENERATION_CHAIN_DEPTH` | 6 | generations kept per table and tenant when there are no checkpoints; with them, only how far a stalled lane may drift before a base is rotated in |
| `GENERATION_CHECKPOINT_SECONDS` | 1800 (0 turns the level off) | how often the lane cuts a checkpoint — the middle level a returning client walks instead of every delta. Only for tables of at least 100,000 rows |
| `GENERATION_BASE_REBUILD_PERCENT` | 100 | rebuild the base once the checkpoints above it weigh this percentage of it |
| `GENERATION_RETIRE_GRACE_SECONDS` | 600 | a pruned generation leaves the manifest at once; its objects survive this long, for clients mid-walk |
| `GENERATION_RETIRE_WINDOWS` | 4 | how many retirements the grace may hold at once — the bound that keeps a slow store from filling the disk |
| `GENERATION_ASYNC_FULLS` | true | the routine full (every depth) is built in the background while deltas keep being cut, then attached behind them; fulls a correctness rule asks for stay with their delta |
| `GENERATION_DEFER_FULLS` | true | while a stream has less time left than three builds of a table's full, that full waits and deltas continue; at 4 × depth generations it is built anyway |
| `GENERATION_WORKERS` | 1 | builders for the early cuts of bursting streams; more re-cut those pairs in parallel, each on its own connections, so a round lasts as long as its longest build. The cadence tick builds in turn whatever this says. Memory: workers × the biggest full's MessagePack size |
| `MUTATION_BACKLOG_PER_PRINCIPAL` | 5000 | configured count limit; admission reduces it to fit the principal byte budget (1,016 with defaults). All tables/operations share one private subject per principal. Legacy direct capture only caps each route. Existing streams require explicit migration; the shared stream ceiling still limits the whole fleet. |
| `MUTATION_RATE_PER_PRINCIPAL` | 0 (off) | writes per second one principal, and one tenant, may send. Beyond it a write is NAK'd with the delay of its place in the queue and redelivered by JetStream when its turn comes: a flood is served at the rate, other tenants' writes are answered as if it were not there, nothing is dropped. `MUTATION_RATE_BURST` (default: one second's worth) is what a quiet client may send at once |
| `ZB_INGRESS_LANES` | 8 (1 to 8) | parallel mutation listeners on the one ingress stream. Each lane pulls up to 64 writes and applies them in one transaction, on its own PostgreSQL writer connection and NATS connection; JetStream spreads the writes across lanes. Measured on one Mac: one lane ~8,500 writes/s, two ~14,000, four ~19,500 ([examples/09-event](examples/09-event/README.md#the-ramp-how-far-one-mac-goes)). Set at start, no rebuild |
| `GC_BATCH_ROWS` | 1000 | how many tombstones the sweeper reaps per transaction |
| `GC_THRESHOLD_MS` | 604800000 (7 days) | the sweeper's age: a tombstone older than this is reaped (floor 60000; `GC_ALLOW_SHORT_THRESHOLD=1` lowers it to 1000, and nothing below one second is accepted: zero would reap everything and read as "never swept" to the checkpoint guard). It is the longest a client may stay offline and still catch up through the chain, with its pending edits |
| `CDC_MAX_AGE_SECONDS` | 3 × cadence | how long a CDC stream keeps an event |
| `CDC_MAX_BYTES` | 128 MiB | a CDC stream's size cap, a disk valve; reserved per tenant on JetStream's storage |
| `CDC_MAX_MSGS` | 10,000,000 | a CDC stream's message cap, a disk valve |
| `READINGS_MAX_AGE_SECONDS` | 86400 (1 day) | how long a tenant's readings stream keeps a sensor reading |
| `READINGS_MAX_BYTES` | 64 MiB | a readings stream's size cap, per tenant and reserved like the CDC cap; full, it drops its oldest readings |

Two inequalities hold them together, both checked by `bridge --diagnose` and at boot:

- `2 × GENERATION_CHECKPOINT_SECONDS < GC_THRESHOLD_MS / 1000` (with checkpoints off: `GENERATION_CHAIN_DEPTH × GENERATION_CADENCE_SECONDS`), or a tombstone is reaped inside the window the chain still ships;
- `CDC_MAX_AGE_SECONDS ≥ 2 × GENERATION_CADENCE_SECONDS`, plus a build and a seed of the largest table, or a returning client finds a chain the stream no longer overlaps. Changing the cadence moves the age with it unless you set the age yourself.

One more rule, for the write path: the writer role's `CONNECTION LIMIT` must hold one connection per ingress lane, one for the sweeper and 32 for enrollments and renewals: `ZB_INGRESS_LANES + 33`. The init template sets 45, enough for 8 lanes. The 32 are a ceiling for a burst: they open on demand and close after a minute unused. With the reader role's 10, the bridge may hold 55 connections, so set PostgreSQL's `max_connections` to 200; at the default 100 the bridge still runs, and says at boot that it may take more than half. On a small managed database, lower the writer's limit instead: the bridge reads it at every boot, prints what it needs on its 🔌 line, and serves fewer enrollments at once when the limit is short. A database set up by an earlier release keeps its limit of 20 until you re-apply `--init-sql`. Re-applying it also puts the limit back to 45: lower it again on a small database.

When the bridge's machine loses power, nothing closes its connections: PostgreSQL keeps them, counted against the limit, until its TCP keepalives give up (39 minutes with Supabase's settings, over two hours on a default Linux). A few crashes in that time and the bridge is refused: `too many connections for role`. The init SQL therefore sets `tcp_keepalives_idle`, `_interval` and `_count` on both roles (30 s, 10 s, 3): a peer that does not answer is dropped after about 60 s. A live, idle connection answers and stays open. A session of the writer role that is silent for 5 s inside a transaction is dropped sooner (`idle_in_transaction_session_timeout`): its locks would hold up the bridge that takes over.

The manifests live in the `generations` KV bucket, keyed `{tenant}.{table}`; the objects in per-tenant `gen-{tenant}` object stores. Why the rules are what they are: [Catching up: the chain and the stream](#catching-up-the-chain-and-the-stream).

**4. Enrollment**: The enrollment variables are with the setup they belong to: [DEPLOYMENT, The NATS identity](DEPLOYMENT.md#the-nats-identity). The main config is the JWT TTL: `ENROLL_JWT_TTL_SECONDS=86_400` (1 day).

**5. CDC configuration:**

- Batch size: `5000` events or `500ms` or `256KB` (whichever first)
- Subject: `cdc.<tenant>.<table>.<operation>` for a tenant's row, `cdc.<table>.<operation>` for a public table
- Message ID: `{lsn}-{table}-{operation}` per event, `batch-<first>-to-<last>` per published batch

**6. NATS configuration:**

- Max reconnect attempts: `-1` (infinite)
- Reconnect wait: `2000ms`
- Flush timeout: `10_000ms` (10 seconds)
- Status update to PostgreSQL: every `100 ms` or `1 MB` of data

**7. WAL monitoring:**

- Check interval: `30` seconds
- Warning threshold: `512MB`
- Critical threshold: `1GB`

**8. Fixed-size internal buffers:**

- Subject buffer: `128` bytes
- Message ID buffer: `64` bytes

The event ring itself (`BASE_BUF`, `RING_BUFFER_COUNT`, `MAX_COLUMNS`) is covered on its own below, since sizing it correctly matters far more than these two — see [Sizing the ring](#sizing-the-ring) below.

**9. Fleet observability**:  `FLEET_POLL_SECONDS`, `FLEET_TTL_SECONDS`, and `SLOT_INVENTORY_SECONDS` and a  per-client `heartbeatMs` option.

See `src/config.zig` for all tunables.

[⬆️](#table-of-contents)

---

## Sizing the ring

These values are not independent, and getting them wrong has a visible consequence.

⚠️ In particular, **`BASE_BUF` is a one-way door**: lowering it after rows have already been processed, meaning **already stored** (ie can be used freely by consumers), means the next write that touches such a row can 🚦 suspend the table, impacting every client.

❗️ The bridge checks this at boot and refuses to start (PROTOCOL.md §9).

The bridge pre-allocates the ring at startup, in **three parts**:

```txt
ring = ( 2^BASE_BUF  +  sizeof(CDCEvent)  +  MAX_COLUMNS × sizeof(ColumnView) )  ×  RING_BUFFER_COUNT
         ^ data:          ^ metadata:          ^ columns:                          ^ number of events
           max bytes        fixed, 488 B         8 B × MAX_COLUMNS — resolved        buffered ahead
           for ONE row      per event            at boot, not a compile constant     of NATS
```

`sizeof(CDCEvent)` is small and fixed regardless of table shape — `columns` is a _slice_ into a separate slab, not an inline array, so this term no longer grows with the widest table you might ever replicate.

Each knob answers a different question:

- **`BASE_BUF`** (log2 bytes, range 10–20) is _how large a single row may be_. Size it to your widest row: a `jsonb` document, a long `text` column, a big array.
- **`RING_BUFFER_COUNT`** (range 1024–1048576, **clamped** to the nearest bound if you go outside it) is _how many events can queue while NATS is unreachable_. 65536 slots ≈ 1 second at 60K events/s. It is also useful for long transactions, like an `ON DELETE CASCADE`. Below that, a NATS blip starts back-pressuring the WAL reader sooner.
- **`MAX_COLUMNS`** is _how many columns one event may carry_ — normally left to auto-detection; override it only to widen the ceiling ahead of a migration or to pin the value across instances. It is resolved **per instance, at boot**:

  - Unset (the default): **auto-detected** from the widest table actually in the publication, rounded up to the next multiple of 8 for migration headroom (a table with 6 columns → `MAX_COLUMNS=8`; see the "MAX_COLUMNS=…" line at boot).
  - `MAX_COLUMNS=<N>`: an explicit override, clamped to 8–1600, that skips auto-detection — set it if you replicate a genuinely wide table, or want to fix the value across instances rather than let each one detect its own.

🚦 A table past the resolved `MAX_COLUMNS` is refused with `TooManyColumns` — loudly, with its events dropped and its clients told why — rather than truncated.

🔔 Changing these values needs a **restart**. See [Restart Rules](#restart-rules)

**Examples**:

- default settings: payload 4 kB, 32 k evt/s, small tables (< 8 cols)

```txt
defaults
12 / 32_768, MAX_COLUMNS=8   =  134 MB data +  10 MB meta +  2 MB cols 
=  148 MB  ← 4 KB/row 
```

- You can increase the slot size if you expect large payloads (64 kB) across larger tables (< 32 cols) and more events (64 k evt/s):

```txt
16 / 65_536, MAX_COLUMNS=32   = 4.3 GB data +  21 MB meta +  17 MB cols 
= 4.3 GB  ← 64 KB/row
```

- if you expect many small events (< 2 kB), and possibly long cascade transactions, or lots of events:

```txt
11 / 131_072, MAX_COLUMNS=8  =  268 MB data +  43 MB meta + 8 MB cols 
=  320 MB  ← 2 kB/row, ~1s at 130K evt/s
```

- if you expect possibly large payload (1 MB) with low event count

```txt
20 /  256, MAX_COLUMNS=128 = 268 MB data + 84 kB meta +  < 1 MB cols
= 269 MB  ← 1 MB rows, wide table, minimum ring length
```

Because `MAX_COLUMNS` is resolved per instance, a static `BASE_BUF × RING_BUFFER_COUNT` table cannot show the true total in one number — the columns term depends on what _your_ publication's widest table looks like.
The bridge computes and logs the exact figure at startup instead, both knobs included:

```txt
info(bridge): MAX_COLUMNS=8 (auto-detected: widest monitored table has 6 columns, rounded up to a multiple of 8)
info(bridge): Event ring: 1048 MB of a 16384 MB limit (6%) — 1024 MB data + 20 MB metadata + 4 MB columns
```

That is the authoritative number for your deployment; the formula above is for back-of-envelope estimates before you have a running instance to read it from.
As a rule of thumb: with `MAX_COLUMNS` at its auto-detected default for a normal table (well under 64), the data slab (`2^BASE_BUF × RING_BUFFER_COUNT`) still dominates.

### A large ring for a fleet hub

What the ring decides is **how long the bridge stays up while NATS is away**: it reads WAL into the ring until the ring is full, then waits, and stops (exit 1) once no slot has been freed for 30 s; its supervisor's restart then waits for NATS and the slot replays (`scripts/scenarios/bridge_nats.py`). A stop loses nothing, so a large ring buys a quicker recovery (the same process resumes within milliseconds) and no restart, not safety.

What it does **not** decide:

- **WAL retention.** PostgreSQL keeps the WAL behind the slot until NATS has acknowledged it, whatever the ring's size. The outage a hub survives without every client re-seeding is bounded by `max_slot_wal_keep_size` (see [Replication Slot Management](#replication-slot-management)): size it with the ring.
- **Large transactions.** A transaction larger than the ring is released to the publisher before its commit; a 2,000,000-row transaction passes through the default ring. A larger ring only lets a bulk `UPDATE` or a cascade be read in one go instead of in steps.

Sized for 4,000 trucks sending 5 messages a minute each (about 333 events/s, one event per message) on a 64–96 GB machine, `BASE_BUF=12`, `MAX_COLUMNS=32`:

| `RING_BUFFER_COUNT` | NATS outage before the ring is full | ring |
| --- | --- | --- |
| 32,768 (default) | about 98 s | about 150 MB |
| 262,144 | about 13 min | about 1.2 GB |
| 1,048,576 (the maximum; a larger value is clamped) | about 52 min | about 4.9 GB |

Measured on a 16 GB Mac (2026-12-18), maximum ring, `BASE_BUF=12`: startup unchanged (0.2 s); 518 MB resident after startup (the metadata is written at startup, the data slab is not); NATS stopped and 1,100,000 rows inserted, the ring full after 14.6 s with 3.1 GB resident; NATS back, drained in 4.1 s by the same process; SIGTERM then exited 0 in 1.1 s.

Plan for the whole figure from the startup line: the data slab becomes resident as the ring is used and stays so. The slab is not locked in memory (`mlock` is not available through the Zig standard library this build uses), so a machine that swaps can page it out; a fleet hub should run without swap. The startup check refuses a ring larger than half the memory limit (the cgroup's in a container), so a 64 GB machine takes up to about 32 GB of ring: at the maximum length, `BASE_BUF=14` (16 KB rows, about 17 GB) still fits; `BASE_BUF=15` does not.

### Two things checked at startup, before a byte is allocated

Both failures are silent and late if left to runtime, so the bridge refuses to start:

| check | refuses when | why not a warning |
| --- | --- | --- |
| **ring vs memory** | `(2^BASE_BUF + sizeof(CDCEvent) + MAX_COLUMNS × sizeof(ColumnView)) × RING_BUFFER_COUNT` exceeds half the process's memory limit | the slab is pre-allocated, so the alternative is an OOM kill under load. In a container the **cgroup limit** is read, not the host's RAM — otherwise a 1 GB slab looks fine on a 64 GB host until the 512 MB cgroup kills it |
| **`BASE_BUF` vs `max_payload`** | `2^BASE_BUF + envelope` exceeds what the NATS server advertises | a row that size packs successfully and is then **rejected at publish time**, with nothing in the data path saying why. That is not a tuning choice, it is a configuration that cannot work |

```txt
🔴 The ring would be 15336 MB — 2048 MB of data (BASE_BUF=11 → 2 KB × RING_BUFFER_COUNT=
   1048576) plus 488 MB of per-event metadata (488 B each) plus 12800 MB of column
   descriptors (MAX_COLUMNS=1600 × 8 B × RING_BUFFER_COUNT) — against a 16384 MB memory
   limit. … Halve RING_BUFFER_COUNT for each step you raise BASE_BUF.

🔴 BASE_BUF=20 allows a 1024 KB row, but this NATS server accepts at most 1024 KB per
   message and the envelope needs roughly 16 KB more. … Lower BASE_BUF to 19 or raise
   max_payload in nats-server.conf.
```

✅ On a healthy start you get the same arithmetic as a fact:

```txt
info(bridge): MAX_COLUMNS=8 (auto-detected: widest monitored table has 6 columns, rounded up to a multiple of 8)
info(bridge): NATS max_payload: 1024 KB (server-advertised) → CDC per-event buffer: 16 KB (BASE_BUF=14, ceiling 20)
info(bridge): Event ring: 1048 MB of a 16384 MB limit (6%) — 1024 MB data + 20 MB metadata + 4 MB columns
```

### What happens when a row does not fit

🚦 The table is **suspended**, and you will see this in the log:

```txt
🔴 SUSPENDING 'orders': a row does not fit in the 4 KB per-event buffer (BASE_BUF=12).
    Fix: restart with a larger BASE_BUF (each +1 doubles it, max 20 = 1 MB) …
```

What this does **not** do is stop the bridge. Every other table keeps replicating. The metric `bridge_refused_tables` rises, and clients of that one table receive a suspension on `$KV.schemas.<table>` (`"reason": "row_too_large"`) telling them their copy is frozen at a known LSN.

➡️ Restart with a `BASE_BUF` that fits and the table resumes; its clients re-seed from the next generation chain.

⚠️ **This is why the metrics endpoint matters.** The event that overflows may arrive years after deployment — someone pastes a large JSON document into a text column — so this is not something you can verify once at install time.

🔔 Alert on `bridge_refused_tables > 0` (Prometheus) or on `SUSPENDING` in the logs (Loki).

**The ceiling is NATS, not the bridge**: `BASE_BUF=20` is 1 MB, which is also **nats-server's default** `max_payload`. A message also carries a subject, headers and MessagePack framing, so a row sized right up to the limit is still rejected at publish time. The bridge reads the server's advertised `max_payload` from its INFO line at connect and tells you where you stand:

```txt
info(bridge): NATS max_payload: 1024 KB (server-advertised) → CDC per-event buffer: 16 KB (BASE_BUF=14, ceiling 20)
```

and warns if the two cannot coexist.

Raising `max_payload` in `nats-server.conf` (up to 8 MB is safe) is possible but affects every client and every subject on that server. The cap also stops a client from writing a row wider than it. JetStream's memory use scales with it — so for genuinely large values, prefer **keeping the blob out of the replicated table** and replicating a reference to it (URL object storage).

[⬆️](#table-of-contents)

---

## NATS streams and buckets

ZeBridge uses two stream families and several KV buckets (schemas, tenants, generations, live) plus per-tenant object stores for the bidirectional flow ZeBridge ↔ NATS ↔ consumer.
The naming is **shared** and declared in [grammar.json](src/grammar.json).

A ZeBridge instance is started with one config. The DBA starts the NATS server with its own config. `grammar.json` is the static wire grammar shared between the two: stream names, subject prefixes, and KV bucket names, declared once (`streams`, `subjects`, `kv`, `cdc_streams`, `open_tenant`, `generations`). Which tables replicate, and how, lives in the database: one `zebridge_catalogue` row per table, written by `zebridge_enable(...)`. The bridge creates what is missing at boot: the MUTATIONS and VERDICTS streams, the `schemas`, `tenants`, `generations`, `live` and `time_manifests` buckets, the CDC stream family, which it also reconciles to the catalogue, and one readings stream per tenant. An existing MUTATIONS or VERDICTS stream keeps the limits it has.

The `live` bucket holds one heartbeat per connected client: its lag on each stream, sent every `heartbeatMs` (30 s by default) and dropped after `FLEET_TTL_SECONDS` of silence. The bridge's fleet monitor reads it for the `bridge_fleet_*` metrics: how many clients are live per tenant, and how far behind each one is.

**Three data flows**:

1. **Bootstrap** (READ): the consumer takes each table's _schema_ (from the `schemas` KV) and seeds it from the **generation chain** (objects + a manifest in the `generations` KV): PG → ZeBridge → NATS/JS.
2. **Real-time CDC** (CDC stream, READ): the consumer receives INSERT/UPDATE/DELETE events as they happen: PG → ZeBridge → NATS/JS.
3. **Real-time ingress** (MUTATIONS stream, WRITE): the consumer updates its local storage and sends the intended change to NATS/JS → ZeBridge → PostgreSQL.

| Stream | Purpose | Retention (default) | Consumer Pattern | Role |
| -------- | ------------------- | ------------- | ----------------------- | -- |
| **CDC** | Real-time egress changes | `CDC_MAX_AGE_SECONDS`, 3 × the generation cadence; `CDC_MAX_BYTES` 128 MiB and `CDC_MAX_MSGS` 10 M as disk valves | Continuous subscription | READ |
| **MUTATIONS** | Private admitted writes | No age expiry, 1 GiB, discard new, bounded aggregate backlog per principal; shared fleet ceiling | Continuous subscription | WRITE |
| **MUTATIONS_ERRORS** | Refused-write diagnostics under admission | 2 h, 64 MiB, discard old | Operator inspection | Service |
| **VERDICTS** | Write verdicts and the revocation ban | 2 h, 1 GB, discard old: the window a missed verdict can be recovered in | Direct get by key | WRITE |
| **READINGS_\<tenant\>** | Sensor readings, `sensors.<tenant>.>`, never through PostgreSQL ([examples/16-archive](examples/16-archive)) | `READINGS_MAX_AGE_SECONDS` 1 day, `READINGS_MAX_BYTES` 64 MiB, discard old | the tenant's archiver and responders | READ |

Besides the streams, the bridge maintains the seeding buckets: the **`generations` KV** holds one chain manifest per `<tenant>.<table>`, and a per-tenant **`gen-<tenant>` object store** holds the full and delta objects the manifest points to. The producer provisions the object stores at runtime, the same way the bridge provisions per-tenant CDC streams.

The CDC stream family is owned by the bridge: at boot it creates any missing `CDC_<TENANT>` stream with file storage, limits retention and s2 compression, and reconciles every existing one to the configured age, byte and message limits, naming each move in its log. The byte cap is deliberately modest, because JetStream `max_bytes` is a reservation against the server's storage budget. It also sets `CDC_PUBLIC`'s subjects authoritatively to `cdc.<tbl>.>` for every catalogue-public table plus `cdc.<open_tenant>.>`. MUTATIONS and VERDICTS are created once and never edited: their limits are the deployment's.

⚠️ **Retention is a correctness parameter.** A client offline past the stream's window re-seeds from the chain, and the chain's cut must still be in the stream: see [Catching up: the chain and the stream](#catching-up-the-chain-and-the-stream).

**Consumers per stream.** Each client opens its own consumers on every stream it reads: one to catch up, reaped by the server 30 s after it goes idle, and one to follow, reaped after 120 s. Count about two per connected device per stream; `CDC_PUBLIC` holds them for the devices of every tenant, and a wave of reconnects adds new ones before the old ones are reaped. nats-server caps each stream at 1000 consumers unless the conf sets a limit, so the conf from `--init-nats` sets `default_max_consumers: 20000` in its `jetstream { limits {} }` block (enough for about 8,000 live devices; confs generated before 2026-12-17 say 5000, and a fleet of 5,000 reconnecting at once was then refused entirely on `CDC_PUBLIC`). Past the cap, a client fails to open with `MaximumConsumersLimit`. Raise it as the fleet grows and restart nats-server; the cap stays as protection against a consumer leak. Memory is the other bound: about 1 MB of server memory per connected client. The clients' consumers keep their state in memory (`mem_storage`): the position is the client's, and on disk the server rewrote one small file per device as it acknowledged, which overloaded it at 5,000 devices ([bench/fleet](scripts/bench/fleet/README.md)).

**Memory that climbs with no load.** nats-server gives freed memory back to Linux in small pieces, and with the usual kernel settings (transparent huge pages `always`, `max_ptes_none` 511) the kernel fills the holes again: after a crowd of clients has left, the memory drops, then climbs back within the hour although nothing happens. It is not a leak. Set `/sys/kernel/mm/transparent_hugepage/khugepaged/max_ptes_none` to `0`, as [Go's guide](https://go.dev/doc/gc-guide#Linux_transparent_huge_pages) advises. The Ansible playbooks do; with Compose, set it on the host, since a container cannot. It needs no restart, but what was already filled comes back only when nats-server restarts.

**Storage reserved per tenant.** JetStream reserves each stream's byte cap up front, whatever it holds: per tenant `CDC_MAX_BYTES` (128 MiB) plus `READINGS_MAX_BYTES` (64 MiB) for a tenant declared to have sensors ([DEPLOYMENT](DEPLOYMENT.md), "Sensors and their archive"), plus a fixed 64 MiB for its manifests' copy for leaves (`KV_generations_leaf_<tenant>`, made when the server has a JetStream domain, as the generated conf has), plus 2 GiB for MUTATIONS and VERDICTS. 50 tenants with sensors reserve about 15 GiB, 800 about 202 GiB; without sensors, about 12 and 152 GiB. Without `max_file_store`, nats-server allows 75% of the disk space free when it starts, so the same conf can start one day and not the next. Set `max_file_store` in the `jetstream` block to what the disk can really hold; if the tenants do not fit, lower the two caps. When the total does not fit, the bridge refuses to start with `StorageResourcesExceeded`. The count of streams itself is cheap: 1000 tenants (3000 streams) took about 180 MiB of server memory and restarted in under 3 s ([scripts/bench/streams](scripts/bench/streams/README.md)).

Consumers use these streams to interact with NATS; the exact names are declared in `grammar.json`.

[⬆️](#table-of-contents)

---

## A power loss on the NATS machine

nats-server acknowledges a publish before it reaches the disk, and flushes every `sync_interval` (2 minutes by default). A process crash loses nothing: the operating system still holds the data. A power loss or a kernel crash loses what NATS acknowledged since its last flush. PostgreSQL, on another machine, keeps everything; what matters is where the slot stands.

Two settings make NATS's loss one that the slot replays:

- **`sync_interval: "5s"`** in nats-server's `jetstream {}` block. `--init-nats` writes it for a new stack; `--update` does not touch that block, so add the line by hand on an older one (the Ansible role does). Changing it needs a restart: nats-server refuses a reload whose `sync_interval` differs, and applies none of the file. Raise `CONFIRM_HOLD_MS` first, then `sync_interval`; lower them in the other order.
- **`CONFIRM_HOLD_MS`** (bridge, default 15000): the bridge confirms a WAL position to PostgreSQL only once NATS acknowledged it that long ago, and answered all that time. Keep it well above `sync_interval`, which is a timer and not a bound: nats-server starts it again only when a flush has ended, and goes on acknowledging during a slow one. With it, the slot never passes what NATS has on disk: after a power loss the bridge replays the lost changes from the slot. Set to 0, the bridge confirms on the acknowledgement, and a power loss can lose changes for good.

What the flush costs nats-server (measured 2026-12-18, `nats bench js pub`, one client, 300-byte messages, file store, nats-server 2.15.4, Apple M2 Pro SSD; three rounds in alternating order for async):

| `sync_interval` | async publish | sync publish (one at a time) | worst latency |
| --- | --- | --- | --- |
| default (2 min) | 218,400–218,700 msg/s | 17,150 msg/s | 4–6 ms |
| `"5s"` | 214,300–217,200 msg/s | 17,230 msg/s | 21–36 ms (async), 4 ms (sync) |
| `always` | 345 msg/s | 319 msg/s | 1.5 s (async), 18 ms (sync) |

Every 5 s costs 1–2 % of the async rate and one pause of a few tens of milliseconds while the flush runs; the 99th percentile does not move. `always` is not an option for the bridge: 4,000 trucks at 5 messages a minute already need 333 msg/s. Measured on macOS; on Linux a flush is `fsync`, so redo the measure on the target disk before relying on these figures.

The bridge need not go down with NATS. When its connection to NATS breaks, or when a stream gives a new message a sequence number already used (it lost its end), the bridge drops the positions it was holding and, once NATS is back, reopens replication from the slot: `🔁 NATS was away or lost messages — reopening replication`. Everything not confirmed is sent again, so a mere network cut makes the clients receive the last seconds twice, which changes nothing in their rows. One loss it cannot see: in a cluster, a stream with a single replica, on a server the bridge is not connected to, that receives nothing afterwards. Use three replicas there (`NATS_REPLICAS=3`).

The same holds for PostgreSQL: at each reconnection the bridge forgets the positions it remembered and trusts the slot. After a takeover by a standby that was behind, they would be ahead of the new server and the slot would skip what it writes next (`scripts/scenarios/postgres_behind.py`). Changes that only the old server had stay in NATS: a standby the bridge must never overtake is `synchronized_standby_slots`, in PostgreSQL.

The hold costs WAL, not speed: PostgreSQL keeps about `CONFIRM_HOLD_MS` more of it, and a bridge stopped with SIGTERM confirms only the positions already held that long, so its next start replays the last seconds, as any restart replays what the slot had not confirmed. A clean stop of PostgreSQL waits for the bridge that long: give its service more than the hold before a kill (the Compose file sets 40 s; Docker's default is 10).

Replay restores the data, not the sequence numbers. The stream grows again from its last flushed message, so new messages take the numbers of the lost ones. A number alone therefore proves nothing: every one a client relies on goes with the `Nats-Msg-Id` of the message it named, checked by direct get.

- **The client's position**, at each reconnect and each time it opens a consumer: behind a leaf the connection survives the hub's power loss and only the consumers vanish. The id is that of the message it applied there, of the message at the stream's end when an idle client moved there, or of the message at its chain's cut when it has just seeded. If NATS holds another message, the client logs `stream rewritten (the message at position N is not the one applied) — position reset` and catches up from its chain.
- **A chain's cut**, before seeding from it. A manifest can survive when the end of the CDC stream does not (each stream flushes on its own timer, and a leaf keeps what its hub lost). The client refuses that chain (`where NATS now holds another message — waiting for the producer's next generation`), and the bridge, which makes the same comparison at each generation tick, replaces it with a full. A new client can wait up to one `GENERATION_CADENCE_SECONDS`.
- **A chain's objects**, by the bridge at the same tick. PostgreSQL records each object, so one NATS lost would stay listed and no client could seed (`ObjectNotFound`). The bridge looks for the newest of each kind, and for all of them on its first pass after a start; when one is missing it logs `is recorded in PostgreSQL and NATS no longer holds it` and builds a full, whether the table changed or not.

The check needs two things. Chains built by an older bridge carry no id ([PROTOCOL](PROTOCOL.md), `cutoff_id`) and are not checked until they are rebuilt. A hub set up before it needs the client grant `DIRECT.GET.CDC_*`: `bridge --init-nats --update` adds it with the same keys, so enrolled devices keep working. **Do it before upgrading the clients**. Without it the check is off and the client logs `the message at N cannot be read: the hub refuses it — the client grants lack direct reads` (warning); The refused read fails at once in both clients (the server names the subject it refuses). During a leader election, or with NATS away, the line is `cannot be read, and the hub did not refuse it` at info level instead: expected, and nothing to fix.

`scripts/scenarios/nats_power_loss.py` plays it, in libzb and zb-client-ts: NATS's store goes back to an earlier copy while NATS is down, with the bridge or without it, and the stream grows back past the clients' positions. Every client matches PostgreSQL: online, offline, fresh, just seeded, following only a table the lost window did not touch, seeding from a manifest that survived (its cut lost, or its object), and connected to a leaf that stayed up. Without the checks, the online clients miss 29 of the 40 rows written after the loss, and the last four kinds 18 of 40. The leaf's manifests follow the hub again by themselves. Its object cache does too, but can stay without a full written just after the loss, under sequence numbers the cache had already passed: a client that seeds through the leaf then goes to the hub, until the next full.

[⬆️](#table-of-contents)

---

## Sweeper

The `bridge_sweeper` companion is run as a daemon that scans periodically PostgreSQL to prune rows marked for deletion.

It uses the `WRITER` role and reaps tombstones older than `GC_THRESHOLD_MS` (7 days by default; the setting sits with the chain's in [Configuration](#configuration), because the two clocks are coupled).

```sh
DATABASE_WRITER_URL=xxx bridge_sweeper [--once]
```

💡 `--once` runs a single pass and exits: 0 when every table was swept, 1 when one could not be (a trigger refusing its DELETE, a lock timeout: `GC failed for table …`, its tombstones stay), 2 when another sweeper holds the lock. A continuous sweeper goes on with the other tables and counts the failures in its first-pass and hourly lines.

**One active sweeper per database.** GC is one promise about the database's history, so one process keeps it. The sweeper holds a session-level advisory lock on its working connection and idles without it: a second sweeper (another bridge's, a forgotten cron) logs `another sweeper holds the database's sweeper lock` and asks again every pass; `--once` says so and exits 2. The lock goes with the connection, so a dropped or reset session stops the sweeping until the lock is held again, and a standby takes over within a pass or two. Connect the sweeper **straight to PostgreSQL**, not through a transaction-pooling proxy (a pooler that swaps the server session under a session lock defeats it; the sweeper asks `pg_locks` at every pass and idles if it no longer holds). Use TCP keepalives, or `idle_session_timeout`, on the server if a dead sweeper's session could linger on a half-open connection.

**The floor never goes down, and moves before anything is reaped.** Each pass first advances `zebridge_gc_watermark` to `now() − GC_THRESHOLD_MS` (never backwards), then reaps strictly before the cutoff that call returned, then reports the count. At every committed state what has been reaped is older than the advertised floor. A longer `GC_THRESHOLD_MS` than before (30 days to 180) leaves the floor where it is: deleted history does not come back; the floor starts moving again when time catches up. The database enforces it (a trigger refuses a lower value, a `DELETE` and a `TRUNCATE`), and the bridge's mutation guard reads the same row inside each write's transaction, so every bridge enforces one floor. The contract is in [PROTOCOL §7.5](PROTOCOL.md#where-the-watermark-is-zebridge_gc_watermark).

A pass at a short retention moves the database's floor for good, and nothing lowers it again, so a test that needs one runs on a database of its own.

Upgrading: re-apply `init.core` and `init.write` (the functions the sweeper and the bridge call are in them). Until `zebridge_gc_floor_acquire()` exists the bridge refuses writes with `GcFloorUnavailable` rather than let them through unchecked.

It reaps tombstone _families_ in order, children first, in batches of `GC_BATCH_ROWS` (1000), so a million expired tombstones is a thousand small deletes, never one transaction.

**Why this**? This garbage collector is standard practice and needed to keep Postgres in sync with replicas, because LOCAL deletes are HARD deletes, but they are **propagated back as soft-deletes** via an `UPDATE SET tombstone ...` by the daemon.
This update is echoed back to every connected client as a CDC event. On an **UPDATE with a tombstone**, the client hard-deletes the row in its replica.

The Sweeper captures this lifecycle to emit lightweight telemetry about the garbage-collected records.

[⬆️](#table-of-contents)

---

## Slots

See [Replication slot management](#replication-slot-management) for details about the CLI slot management tools `--view-slot(s)` and `--drop-slot`.

[⬆️](#table-of-contents)

---

## One database per client

Small clients share one database, each with its own tenants. A client given its own database on the same PostgreSQL server needs one more step: roles belong to the server, and `CONNECT` is granted to `PUBLIC` by default, so another client's login can open the database and read its catalogue (table and function names), though not its rows.

Lock each client database as the administrator, when it is created and whenever its roles change (repeating it is harmless):

```sh
psql "<admin url>" -v db=client_b -v roles='client_b_portal, client_b_writer' -f deploy/postgres/lock_database.sql
```

Name **every** role that connects to it, the bridge's included: its reader and writer (`DATABASE_READER_URL`, `DATABASE_WRITER_URL`), the replication user, the sweeper's, and the client's own logins; a role left out is refused at its next connection. It revokes `CONNECT` from `PUBLIC`, grants it to the roles named, then ends every open connection to the database whose role may no longer open one. That last step matters behind a pooler: a revoke does not close connections already open, and Supavisor's transaction pool kept one open, so another client's login still got in until it was ended. Then check the whole server, from any database:

```sh
psql "<admin url>" -f deploy/postgres/audit_connect.sql
```

It lists the databases still open to `PUBLIC` and the connections opened before a revoke; on a server holding one database per client, both lists are empty. `bridge --diagnose` checks its own database the same way, so an Ansible deploy stops on it: a finding when the database is open while others on the server are locked, or when a connection outlived a revoke; a warning when it is open beside other databases none of which is locked (a development server looks the same). Tested on Supabase (PostgreSQL 17): after the lock, another client's login is refused directly and through Supavisor in session and transaction mode, and the client's own login still connects. Supabase's own `postgres` database is left out: its services connect through `PUBLIC`'s grant. A client that must share nothing at all gets its own Supabase project (its own server).

[⬆️](#table-of-contents)

---

## Architecture & Internals

Once the publication is created, a bridge runs one replication slot and processes the WAL in order.

> [!IMPORTANT]
> One instance of a bridge = one slot, one port

```sh
set -a; source .env.bridge; set +a &&\
bridge --pub my_pub --slot my_slot
```

With Postgres replication set to 'logical', we use a log-based Change Data Capture (CDC) with the native  `pgoutput` (v1) logical decoding plugin to stream WAL changes in _binary_ format.

We use `REPLICA IDENTITY DEFAULT` to limit the volume, thus increase the speed of the emitted data by `pgoutput`.

🔔 The price is, on every table, a _primary key_.

**The message format**:

- CDC events and chain rows travel as MessagePack — compact, type-safe, fast (it keeps the int/float/binary distinctions JSON loses).
- Schemas travel as JSON in two shapes (PostgreSQL and SQLite), so a client builds its local tables in either. Every write carries a message id, for idempotent at-least-once delivery.
- Snapshots (deltas) travel as Zstd compressed chunks to the consumer.

### The main loop PG/ZB/NATS

1. **Read the WAL.** One thread follows PostgreSQL's logical replication stream (`pgoutput`), in order.
2. **Decode into a fixed buffer.** Each change is decoded into a pre-allocated slot — memory is bounded at startup, not grown per event.
3. **Batch to NATS.** Decoded events are published to JetStream in batches, closed by a count, an age or a size (see [Configuration](#configuration)).
4. **Acknowledge.** Only after JetStream confirms does the bridge ACK that position to Postgres (no data loss).
5. **Reclaim**: Postgres can then reclaim WAL. If the bridge crashes, Postgres keeps the unpublished WAL — nothing is lost.

```txt
PostgreSQL WAL → Bridge → NATS JetStream
              ↑            ↓
              └─── ACK after JetStream confirms
```

Egress (Postgres → NATS) is a **push**: the bridge publishes as changes happen.

**Backpressure**: NATS slow/full → Bridge can't get JetStream ACK → Bridge stops ACK'ing PostgreSQL → WAL accumulates.

### The NATS/Consumer loop

Bootstrap and ingress (consumer ↔ NATS) are **pull**: the consumer pulls CDC and chain objects at its own pace and publishes its writes on its own subject.

The client keeps its own position: the last stream sequence it applied, stored in its replica. After a restart it reads on from there. The CDC streams use limits retention, so an event ages out after `CDC_MAX_AGE_SECONDS` whether anyone read it or not; a client that fell behind that window re-seeds from the chain.

**Backpressure**: a slow client only falls behind; neither the stream nor the bridge waits for it.

### Seeding

A client that missed part of the stream reloads from the generation chain, a snapshot per table and tenant the bridge cuts on a cadence; see [Catching up: the chain and the stream](#catching-up-the-chain-and-the-stream).

### Memory Management

The ring buffer is pre-allocated once at startup, in three parts: a fixed-size event slab, a data slab for row bytes, and a columns slab for column descriptors. Decoding a WAL message writes column values directly into that pre-allocated space — there is no per-column heap allocation on the hot path, and nothing to free afterward. The SPSC queue between the two threads carries only slot indices, not owned data; a slot is returned to the free pool once its batch is published, and the next event reuses the same memory.

**Arena allocator** (a separate, smaller one, for the encode/publish step):

- Reused once per flush, reset (not freed) between flushes.
- Backs the MessagePack value trees built for one batch.
- Avoids one malloc per column per event.

### Replication Slot Management

In short:

**On startup:**

1. Bridge creates replication slot (if not exists)
2. On a new slot, starts from the current LSN (no history); on an existing slot, from its confirmed position

**During operation:**

- Bridge sends status updates every 100ms or 1MB of data, whichever comes first
- PostgreSQL prunes WAL up to last ACK'd LSN

**On shutdown:**

- Bridge sends final ACK with last confirmed LSN
- Postgres' replication slot preserves position for restart

There is **no automatic slot cleanup** because an instance can be stopped and restarted on the fly, as a normal process.

> [!WARNING]
> If you retire an instance (say `--slot my_slot`), drop its slot: otherwise PostgreSQL keeps all WAL from the slot's last position, and it grows without limit.

In details: A bridge creates its replication slot at its first start and leaves it in place when it stops: the slot is the bridge's bookmark in the WAL, and a restart resumes from it without a client noticing. That bookmark is also a promise PostgreSQL keeps on the bridge's behalf. Every WAL segment written after the slot's `restart_lsn` is retained on disk until the slot confirms it, so a slot that nobody reads, an instance stopped for good or renamed, keeps the WAL growing at the database's full write rate while every dashboard of the bridge that matters stays green. Three settings decide how far that goes:

| setting | role | what it means for a slot |
| --- | --- | --- |
| `max_wal_size` | a checkpoint trigger, not a limit | PostgreSQL starts a checkpoint when WAL grows past it; a checkpoint recycles segments only if nothing still needs them. A slot needs them, so WAL grows past this value without a word |
| `wal_keep_size` | a floor | segments kept for standbys that stream **without** a slot; `0` by default and irrelevant to the bridge, which has one |
| `max_slot_wal_keep_size` | the hard limit | once a slot's retained WAL passes it, the next checkpoint discards those segments and marks the slot `lost`. The bridge refuses to start on a lost slot: drop it, start once with `ZB_FEED_RESTART=1`, and every client re-seeds from a fresh full |

`-1`, PostgreSQL's default for the hard limit, means "retain for ever", which is a full disk instead of a lost slot; a value like `10GB` turns the worst case from an outage of the database into a re-seed of the clients. PostgreSQL also states the runway itself: `pg_replication_slots.safe_wal_size` is how many more bytes can be written before the slot is invalidated, and `wal_status` moves from `reserved` through `extended` and `unreserved` to `lost` on the way. The bridge's inventory publishes the retained bytes per slot on `/metrics`, warns at boot when its own slot reads `unreserved`, and gives an operator the whole picture from a shell:

**The CLI commands**:

```sh
bridge --view-slots                                   # every slot: active, pid, LSNs, retained WAL
bridge --view-slot my_slot                            # one slot
ADMIN_DATABASE_URL=xxx bridge --drop-slot my_slot     # an INACTIVE slot only; frees its retained WAL
```

The views read with the bridge's own `DATABASE_READER_URL`. The drop needs an admin URL passed for the invocation, refuses an active slot (stop that bridge first), and says how much WAL it freed. An inactive slot whose retained figure grows is an abandoned instance.

💡 how is my slot going?

```sql
#psql>
SELECT slot_name, active,
         pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag
  FROM pg_replication_slots
  WHERE slot_name = 'my_slot';

slot_name | active |   lag
-----------+--------+----------
 my_slot   | t      | 56 bytes

SELECT slot_name, active,
         pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag
  FROM pg_replication_slots;

 slot_name | active |   lag
-----------+--------+----------
 zb_probe  | f      | 1289 MB
 my_slot   | t      | 56 bytes
```

💡 Drop one if unused:

```sql
#psql>
SELECT pg_drop_replication_slot('my_slot');
```

💡 Clean the WAL with:

```sql
#psql>
CHECKPOINT;
```

#### When the slot is lost

A slot is lost when PostgreSQL discarded WAL the bridge had not read yet: the bridge was stopped too long, or fell too far behind, past `max_slot_wal_keep_size`; a failover to a standby that did not carry the slot; or a drop. The changes in that window are gone from the feed, and nothing in the CDC streams' numbering shows the hole, so the bridge refuses to resume on a lost slot. Recover once:

```sh
ADMIN_DATABASE_URL=xxx bridge --drop-slot my_slot   # if the lost slot is still listed
ZB_FEED_RESTART=1 bridge                              # the first start only, then remove it
```

With Compose, from its directory:

```sh
docker compose stop bridge
docker compose exec postgres psql -U postgres -d zebridge -c "SELECT pg_drop_replication_slot('zb_slot')"
ZB_FEED_RESTART=1 docker compose up -d bridge    # this start only
docker compose up -d bridge                      # once it runs: the same container without it
```

`ZB_FEED_RESTART=1` makes the bridge's start on its new slot a new feed: the CDC streams are recreated empty, the next tick builds a full for every table, and every client re-seeds from it, so the lost window is filled from the database. It is opt-in because a new slot can also be a second bridge next to a running one, whose streams it must not delete. `bridge --diagnose` says which case you are in.

A client that stays connected notices by itself: its stream has a new creation time, so the library logs `stream recreated`, resets its position, re-seeds the table from the new full and reads on. The app does nothing; the re-seeded tables come back in the poll report's `seeded` (libzb), or as an `onChange` with no event (TypeScript).

### Reconnection Handling

**PostgreSQL reconnection:**

- Connection lost → Bridge waits 5 seconds
- Reconnects and resumes from the slot's confirmed LSN
- Metrics track reconnection count

**NATS reconnection:**

- Automatic (handled by `nats.zig`), retrying for ever; the timings are in [Configuration](#configuration)

### Catching up: the chain and the stream

A table reaches a client by two paths. The **stream** carries every change as it happens, and a client that keeps reading never needs anything else. The **chain** is for what a client missed when away: a snapshot the bridge cuts on a cadence, once per table and tenant, that any number of clients reload from without touching PostgreSQL.

#### What the producer builds

Every `GENERATION_CADENCE_SECONDS` the bridge walks the published tables and, for each tenant of each table that moved, cuts a **delta**: the rows whose version moved since the last cut, tombstoned rows included, because a tombstone is how a delete travels. Which tenants moved is one question per table, whatever their number: a tenant where nothing moved costs PostgreSQL nothing and NATS a few requests. A table that allows physical deletes is the exception: each of its tenants is visited every time (about 34 round trips to PostgreSQL), since a deleted row leaves nothing behind but a smaller count.

Every `GENERATION_CHECKPOINT_SECONDS` a background lane cuts a **checkpoint**: every row that moved since the previous checkpoint, tombstones included. It is the middle level — one object that covers a whole window of deltas, so a client that was away for hours walks a handful of checkpoints instead of hundreds of deltas, and never reloads the table for being away.

A **base** — the live rows only, since a client applies it as a wipe and a reload — is cut when only a base can carry what happened (a hard delete on a table without the soft-delete guard, a truncate, a changed column shape, a re-seed asked with `zebridge_reseed`), when a delta would carry more than half the table (a burst re-stamping the same rows would otherwise put them in every delta), and, routinely, when the checkpoints above it weigh more than it does (`GENERATION_BASE_REBUILD_PERCENT`): past that bar a returning client pays more to walk them than to reload. `GENERATION_CHAIN_DEPTH` rotates a base in only when the lane has stalled and no checkpoint stands above the base. The objects are MessagePack compressed with zstd, streamed straight into the tenant's object store — the producer never holds a table in memory — and a manifest in the `generations` bucket names the chain.

A client that was away applies the deltas cut after its watermark when the oldest of them begins at or before it, so the chain continues from where the replica stands; when no kept delta reaches that far back, it applies the checkpoints that cover the absence and then those deltas; and it reloads the base only when nothing covers the absence, or when its watermark is older than the sweeper's `gc_watermark` — past that, a delete it missed may have had its tombstone reaped, and only a base states absence. Either way it then resumes the stream at the sequence recorded in the manifest.

The `gc_watermark` is the sweeper's marker (the one row of `zebridge_gc_watermark`): no tombstone older than it is guaranteed to still exist. The client reads it from the chain's manifest, since its own copy is as old as the client.

#### The one rule

That resume works only if the stream still holds the manifest's cut. The newest cut is at most one cadence old, so the stream must keep at least **two cadences** of events, plus the time a build takes and the time a client needs to apply it. `CDC_MAX_AGE_SECONDS` defaults to three cadences, and `bridge --diagnose` refuses less than two. The producer builds one table for one tenant at a time and walks every such pair in turn, so a tick costs the sum. Measured on a laptop over local TCP, one pair:

| step | time |
| --- | --- |
| the pair holds 75,000 rows (19 MB raw, 2.7 MB compressed): the full built, compressed, uploaded, manifest written | 0.21 s |
| the same table on a tenant with no rows to speak of: the fixed cost of any build (connection, snapshot, queries, upload, manifest) | 56 ms |
| a fresh libzb replica applies the 75,000-row full | 1.6 s |
| a fresh browser or Node replica applies it | 1.6 s |

So a build costs about 60 ms plus 2.3 µs per row, and 60 ms + 75,000 × 2.3 µs is the 0.21 s above; a delta of the same rows costs the same again. Every generation's log line carries its build time and its breakdown (query, encode, zstd, upload), so a deployment reads its own numbers and sums them per tick.

Two other limits end the stream's window before the age does: `CDC_MAX_BYTES` and `CDC_MAX_MSGS`. They are disk valves, and a burst of large rows can make them cut the window to seconds while the age still reads as three comfortable cadences. The fleet monitor measures the window each stream really holds (`bridge_cdc_window_seconds`) and flags one that is pruning under two cadences (`bridge_cdc_window_short`).

The producer does not wait for the cadence when a stream moves fast. The publisher marks a stream hot the second a burst starts, and the producer then re-cuts any table whose cut is about to fall off that stream, an empty delta if nothing moved, so a returning client always finds a cut it can splice on. The reaction time is a second; what it cannot beat is a burst that fills a whole cap inside that second, and a cap should therefore hold at least a few seconds of the worst burst you expect.

#### When the rule breaks

Nothing resumes past a hole. A client whose manifest's cut is older than the stream's oldest message says `chain predates the stream` and waits; the producer sees the same thing at its next tick and cuts a delta with a fresh cut, empty if the table did not move, so the wait is at most one cadence. A client that stayed connected but stopped reading for longer than the window, a phone in the background, a throttled tab, sees the jump in sequence numbers on its next message and reloads from the chain at once. If the stream prunes faster than a build, the producer retries the build three times and then says so; the next step, pausing publication for one build while the WAL absorbs the burst, is not built yet.

The sweeper's clock is coupled to the same chain: what the chain promises must stay under `GC_THRESHOLD_MS`, or a tombstone can be reaped inside the window a client still catches up through. With checkpoints on, the promise is `2 × GENERATION_CHECKPOINT_SECONDS`; with them off, `GENERATION_CHAIN_DEPTH × GENERATION_CADENCE_SECONDS`. `bridge --diagnose` refuses a configuration that breaks it and the boot warns. The knobs are together in [Configuration](#configuration) below.

[⬆️](#table-of-contents)

---

## Mutation admission cutover

Build the bridge and client transports from this checkout using Zig 0.17; old packaged binaries/images do not contain the new commands. Admission is a separate NATS-only process, `bridge --mutation-ingress`. Set the worker's `MUTATION_ADMISSION=1` and the same limits on both. Deployment defaults use 64 MiB per principal, a 64 KiB message ceiling, 1 GiB total, and rate 100/burst 200. The effective default count is 1,016. Set `ZB_LEAF_NAMES` to the registered, space-separated leaf namespaces so their two-token principals are subscribed. Root principals continue to work without changing client mutation messages.

For an existing public `MUTATIONS` stream, keep its old worker running until all accepted writes are applied. Stop competing stream/configuration changes and admission during the cutover. Review/archive legacy dead letters; the migration refuses a nonempty stream. With current bridge binaries and the hub service credential in `NATS_URL`, `NATS_CREDS` and `NATS_JS_DOMAIN`:

```sh
scripts/scenarios/.venv/bin/python deploy/migrate-mutations.py           # read-only plan
scripts/scenarios/.venv/bin/python deploy/migrate-mutations.py --apply   # explicit cutover
bridge --mutation-ingress --check
```

The script changes capture subjects only after observing an empty queue, rechecks in-flight writes before changing limits, and restores public capture if one arrived. It preserves stream identity and sequence history and removes only idle old-filter consumers. It never purges queued writes. During the brief capture gap clients receive no successful durable PubAck and retain their outbox for retry. Start admission, then restart workers with `MUTATION_ADMISSION=1`; verify an actual client write reaches PostgreSQL, echoes and clears its outbox. A published message's original PubAck comes from JetStream after private persistence. Refused-write diagnostics use a separate bounded stream; accepted writes do not expire by age.

Apply the current init SQL and register `zebridge_leaf_scopes` before inviting scoped devices. Update libzb/TS query routing before tightening leaf grants. Before re-enrolling a device under a scoped identity, drain or explicitly preserve its pending local outbox; keep its old replica until that is verified. Use matching tenant lists in PostgreSQL, minted credentials and deployment settings. Prepare hub manifest projections with a running updated bridge, or `ZB_LEAF_TENANTS="demo storm" bridge --mutation-ingress --prepare-projections`. See [Leaf nodes](LEAF_NODES.md) for scoped identities, both credential replacements, legacy cache retirement and old-key revocation.

## A supported deployment

The supported shape is a single active hub under supervised restart ([README](README.md#scaling-and-availability)). A supported deployment means restart policies and health monitoring (the Compose file sets `restart: unless-stopped`; the Ansible route runs under systemd), disk alerts, durable NATS volumes and preserved credentials, PostgreSQL backups with point-in-time recovery suited to the deployment, and a documented procedure to rebuild the hub on another machine with its recovery time measured and the data a restore can lose stated ([Hub checkpoints and recovery](#hub-checkpoints-and-recovery)). Restarting a process handles a crash; rebuilding elsewhere handles losing the server, and a drilled restore from a real backup is still open work. Automatic failover would need NATS clustering, PostgreSQL availability and explicit coordination of bridge ownership and background work; it can come if users need recovery in seconds rather than an operator-led restoration.

## Hub checkpoints and recovery

Leaf caches do not replace a hub backup. `deploy/backup-hub.py` produces a coordinated PostgreSQL recovery point for the private admission queue. It temporarily pauses durable capture, drains already accepted writes, runs `pg_dump -Fc`, and saves current public NATS configuration, bridge service credentials, rendered SQL bootstrap, checksums and the exact resume configuration. It resumes capture even on ordinary failure. Directory mode is 0700 and files 0600; the bundle contains application data and online credentials. Encrypt it and copy it to a separately managed offsite destination. Keep `operator.store`, deployment vault, TLS material and any other service credentials backed up separately, offline where appropriate.

Set `ADMIN_DATABASE_URL` for pg_dump, both runtime database URLs for the bootstrap, and the hub NATS environment. Review the read-only plan first:

```sh
scripts/scenarios/.venv/bin/python deploy/backup-hub.py /secure/checkpoints/point-001 --config /etc/zebridge/nats-server.conf
scripts/scenarios/.venv/bin/python deploy/backup-hub.py /secure/checkpoints/point-001 --config /etc/zebridge/nats-server.conf --apply
```

Use a new destination each time. Only a successful run with `manifest.json` is complete; verify its file SHA256 checksums. A timeout leaves accepted queue data intact. If the backup process or host is killed while capture is paused, use its saved `resume-mutations.json` to restore the exact original stream configuration before resuming service. The script does not provision offsite storage, encryption, backup scheduling or high availability.

To recover onto an isolated replacement hub:

1. Verify the bundle and preserve the same operator/account identity, current revocations and required service credentials. Recreate the database/roles and apply the saved bootstrap (with deliberate new role passwords/URLs if necessary), then restore `database.dump` using `pg_restore --clean --if-exists --no-owner`. Recheck grants, role ownership, extensions and publication settings for that environment.
2. Start **fresh** NATS storage under that identity and domain, with the recovered trust block adapted to the new server's TLS/listener/storage paths. Do not reuse an unrelated operator. Start admission with the registered leaf namespaces and matching limits.
3. Start one bridge with a **new logical slot** and `ZB_FEED_RESTART=1`. This clears restored generation bookkeeping and rebuilds the authoritative feed/snapshots from PostgreSQL. Do this before other bridges or clients use the replacement. Remove the restart flag for normal starts; never point it at a surviving active feed.
4. Verify a returning replica notices the new stream identity and converges to restored rows, a fresh device seeds correctly, and a new mutation commits/echoes/clears its outbox. Rebuild regional caches against the replacement before reopening access. An old local snapshot may contain post-checkpoint data and must not be mistaken for the restored authority.

The recovery point is the database snapshot in the last completed bundle. Later writes, even previously acknowledged ones, may be lost after total hub loss. The disposable `hub_recovery.py` scenario proves restore and native returning/fresh-client convergence with a scoped principal; it does not establish a production RPO/RTO or verify a particular offsite copy. Run a restore drill on the actual backup destination and monitor WAL, queue, disk and backup age.

# Security model

What ZeBridge enforces, who has to configure it, and what breaks if they get it wrong.

⚠️ **Status is marked throughout.** ✅ built and tested. 🚧 designed, not built. A claim
without a mark is not a claim.

The one sentence the rest follows from:

> **A client never writes. It asks, and state arrives through CDC.**

The write path carries a *request*. PostgreSQL decides what happens to it. The replica is
a projection of what PostgreSQL actually did, so a refused write cannot produce state — no
phantom row to detect, no undo to apply. That holds against a hostile client, not just a
buggy one (PROTOCOL.md §7.0).

---

## Part 1 — The DBA

### 1.1 PostgreSQL: four roles, and why they are separate

| role | holds | must never have |
| --- | --- | --- |
| **`postgres`** (admin) | creates roles, runs `bridge --init-sql | psql`, owns tables | to appear in `.env.bridge`. It is not a bridge credential |
| **`bridge_reader`** | `SELECT` + `REPLICATION` — plus one deliberate exception: `INSERT`+`DELETE` on `zebridge_generations`, and `UPDATE` of only the columns that attach a full or a checkpoint to a generation and retire it (`has_full`, `has_checkpoint`, `ckpt_lower`, `obj_bytes`, `retired_at`, `full_sorted`, `ckpt_sorted`), the generation producer's own bookkeeping, because the content query must run as the reader (SELECT-everywhere + `zb.tenant` RLS), and the bookkeeping row is written by that same connection — after the objects and manifest are live, so it never vouches for artifacts that don't exist (append-only by privilege; `scripts/scenarios/generations.py` proves the boundary) | any write privilege on user data. It is *physically* unable to write anything a client reads |
| **`bridge_writer`** | per-table `SELECT, INSERT, UPDATE, DELETE`, granted one table at a time | `SUPERUSER`, `BYPASSRLS`, or ownership of a tenant-scoped table it writes (unless that table is `FORCE ROW LEVEL SECURITY`). Each exempts it from the policies that make RLS enforce writes; the bridge refuses to start with any of them (`WriterBypassesRls`) |
| **`zebridge_inviter`** | no login: `EXECUTE` on `zebridge_invite()` only, granted by the DBA to a backend's own login. The function (`SECURITY DEFINER`) writes the invite row, refuses a revoked principal and a lifetime over 30 days | any table privilege. It can create invites; it cannot read a code, spend or extend one, or delete one, so revoking stays with the admin |

There is **no tenant role.** A tenant is a column value, not a login. One writer role serves every principal; who they are arrives as a session setting, and PostgreSQL resolves the tenant from it. Adding a tenant is a row in a mapping table, never a `CREATE ROLE`.

✅ `scripts/scenarios/writable.py` — asserts the refusal *and* the SQLSTATE, so a verdict naming the wrong reason fails the test.

✅ Row-level refusal verified end to end: the bridge stamps the authenticated principal into the session (`set_config('zb.principal', $1, true)`, one mutation per transaction), PostgreSQL resolves it to a tenant through `zebridge_user_tenants`, and a row belonging to another tenant is refused — `42501 new row violates row-level security policy` — with the verdict reaching the client immediately, since that SQLSTATE is classified permanent.

**Granting a principal a tenant needs no restart.** The mapping is resolved *inside the policy*, as a subquery evaluated per statement, against a `zb.principal` the bridge sets per transaction. No Zig code reads `zebridge_user_tenants` and nothing caches it, so

    INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('carol', 'acme');

takes effect on the very next mutation.
Restarting the bridge for it is pointless. A new NATS principal needs no restart either: `/enroll` mints its JWT. A change to which tables are tenant-routed is a catalogue row, and a running bridge reloads it at COMMIT.

**Risk if wrong.** A `bridge_writer` that is a superuser, has `BYPASSRLS`, or owns a tenant-scoped table it writes (one not `FORCE ROW LEVEL SECURITY`), or a writable tenant-scoped table whose row-level security is disabled, disables the tenant policies: writes still succeed, so nothing looks broken. `CREATE USER … NOBYPASSRLS` in init.write applies only when the role does not exist yet, so the bridge checks all four on the writer's own connection before any mutation lane starts and refuses to start (`WriterBypassesRls`, `src/writer_rls.zig`); `bridge --diagnose` counts them. ✅ `scripts/scenarios/writer_rls.py` (the hole itself, then each refusal, and FORCE as the exception). `bridge_reader` with a write grant makes "the read path cannot write" false while the logs stay identical; that one is visible only in `pg_roles`.

### 1.2 PostgreSQL: opening a table, and the only supported way

`bridge_writer` starts with **no table privileges**. Ingress is closed until a DBA opens a table, so a new table is never silently writable. Three shapes, each a fixed sequence of calls — not one function each, because the calls compose (a writable table is also tenant-scoped; a public table is neither) and skipping one leaves a table that *looks* finished but silently isn't. Every function referenced below is defined once, in `init.write.template.sql` (or `init.core.template.sql` for `zebridge_catalogue`) — `grep` for the name.

**Readable via CDC (public — every tenant, every subscriber sees it).**

```sql
SELECT * FROM zebridge_enable(
    'public.currencies'::regclass,
    public_reason => 'ISO list — identical for every tenant',
    publication   => 'my_pub',
    dry_run       => false
);
```

⚠️ **The reason is mandatory.** A public table is a `zebridge_catalogue` row with `tenant_col IS NULL`, and the table's CHECK forces a recorded `public_reason` — who decided this table is public, and why. The event trigger refuses a bare `ALTER PUBLICATION ... ADD TABLE` for a table that is neither tenant-scoped nor in the catalogue. Deliberately: a bare `ALTER PUBLICATION` publishes with no row filter and no RLS, sending every row to every subscriber, and nothing in the bridge can detect that — it is a pass-through by design.

✅ Manual for the refusal itself; 
✅ `scripts/scenarios/render.py` proves the guard **exists** after a render: a dollar tag eaten by `envsubst` would drop it silently.

`SELECT * FROM zebridge_audit_publications();` answers *is anything published without being scoped?* — the invariant a pass-through bridge cannot check for itself.

**Writable from the edge.**

```sql
SELECT * FROM zebridge_enable(
    'public.orders'::regclass,
    writable      => true,
    version_col   => 'updated_at',
    tombstone_col => 'deleted_at',
    tiebreak_col  => 'last_writer',
    publication   => 'my_pub',
    dry_run       => false
);
```

The call also writes the table's `zebridge_catalogue` row (`version_col`,
`tombstone_col`, `tiebreak_col`) in the same transaction; the bridge reads the catalogue
at boot and again on every catalogue row the WAL carries, so a running bridge picks
the table up at COMMIT. The catalogue is the bridge's only source of per-table rules.

This grants the table (`SELECT, INSERT, UPDATE, DELETE`, and refuses the four bridge-owned
tables by name: `zebridge_ddl_events`, `zebridge_gc_watermark`, `zebridge_user_tenants`,
`zebridge_invites`) and attaches the triggers that make the columns named in the catalogue
true for *every* writer, not just the bridge: `zebridge_bump_version_t` stamps the version
column when a statement leaves it alone, `zebridge_soft_delete_t` turns a DELETE into a
tombstoning UPDATE when a tombstone column is given. Skip either argument and that guarantee
is fiction — the column exists, but nothing enforces what it's supposed to mean, and it
produces no error: writes still succeed, deletes still "work". `zebridge_audit_write_guards()`
reports what is actually attached, to compare against the catalogue.

**Tenant-scoped (multi-tenant, routed per row — many tenants share one bridge, one
publication, one stream family).**

`zebridge_enable()` is the entry point — one call writes the `zebridge_catalogue` row
and does grants, guards, RLS (read and write), and publication registration together,
atomically, and prints what it did as its own return table:

```sql
-- The table needs a NOT NULL tenant column, and every writer needs to be in this table —
-- one row per membership: a principal may belong to several tenants, and then every
-- write must name its tenant (an omitted value is filled only from a single membership).
INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('alice', 'acme');

SELECT * FROM zebridge_enable(
    'public.orders'::regclass,
    tenant_col    => 'tenant_id',
    writable      => true,
    version_col   => 'updated_at',
    tombstone_col => 'deleted_at',
    tiebreak_col  => 'last_writer',
    publication   => 'my_pub',
    dry_run       => false
);
```

The catalogue row (`tenant_col`, `version_col`, `tombstone_col`) lands in the same
transaction; the bridge reads the catalogue at boot and on every catalogue row the WAL
carries, so a running bridge picks the table up at COMMIT.

`zebridge_audit_write_guards()` reports what triggers/policies/RLS state are actually
attached to a table, to compare against what the catalogue claims. Reads
routing correctly is not evidence writes are scoped — they are two different mechanisms,
on two different sides of the bridge, and neither implies the other; check both.

For a table that only needs read scoping (no `writable => true`), or to compose the pieces
by hand for a case `zebridge_enable()` doesn't cover, the underlying functions are still
callable directly: `zebridge_grant_edge_writes`, `zebridge_install_write_guards`,
`zebridge_scope_writes_by_tenant`, `zebridge_scope_reads_by_tenant` — each documented at
its own definition in `init.write.template.sql`/`init.core.template.sql`.

⚠️ `zebridge_scope_publication_to_one_tenant()` is a different shape entirely — it pins a
publication (and therefore the bridge) to **one** tenant value, for one-bridge-per-tenant
deployments. It is not the multi-tenant, per-row path above, and does not compose with it.

**The publication itself — where its name comes from, and how tables reach it.**

A ZeBridge publication is **created by name, on request, and never as a side effect**.
The templates create none: `zebridge_create_publication('my_pub')` is the only supported
way to make one, and `zebridge_enable(..., create_publication => true)` calls it for you.
Neither has a default name.

That function exists because the name is not the whole story. Three tables must be in
**every** publication a bridge attaches to, and a hand-written `CREATE PUBLICATION`
leaves all three out:

| table | what its absence costs that bridge |
| --- | --- |
| `zebridge_ddl_events` | never learns a schema changed — clients keep the old shape |
| `zebridge_gc_watermark` | clients have no offline-window watermark to read |
| `zebridge_user_tenants` | `$KV.tenants` is never populated: PROTOCOL Step 0 fails for every client |

None of that is visible from outside. The publication is not empty, the bridge boots, the
feed carries user rows, and every health check is green. `zebridge_create_publication`
attaches the three; the write half's own install attaches `zebridge_user_tenants` to every
publication that already exists, so the two orders (core→write→create, core→create→write)
both end complete.

The templates take no publication name. `bridge --init-sql` appends
`zebridge_create_publication('<name>')` when `BRIDGE_CDC_PUBLICATION` is set, and the bridge
needs it (or `--pub`) to boot: unset stops the boot. Migrations name their publication as
an argument.

Tables reach a publication by exactly three paths, all funnelled through the publication
guard: a migration calling `zebridge_enable(..., publication => 'pub_x')`;
`zebridge_create_publication` for the three bridge-owned tables above; and
`zebridge_scope_publication_to_one_tenant()` for the one-bridge-per-tenant shape.

Divergence cannot end in a half-state. A bridge given no publication at all — no `--pub`,
no `BRIDGE_CDC_PUBLICATION` — refuses to boot rather than falling back to a compiled name;
one naming a missing publication refuses to boot (`PublicationNotFound`, with the hint);
one naming an existing publication that lacks a table simply never sees that table — no
CDC, no boot schema — which the boot log's explicit table list
(`Publication '…' verified (N tables: …)`) is there to make visible. A migration naming
a publication that does not exist fails hard: the `ALTER PUBLICATION … ADD TABLE` inside
`zebridge_enable()` raises, and the transaction rolls back **everything** the call did —
grants, guards, RLS included — so `mix ecto.migrate` stops with nothing half-applied.

**A dedicated publication** (the bridge's, under another name than the default) is created in the same migration that populates it, atomically
and with no env var anywhere:

```sql
-- One call. It creates pub_orders AND attaches the three bridge-owned tables, which
-- is the half a hand-written CREATE PUBLICATION silently skipped.
SELECT * FROM zebridge_enable('public.orders'::regclass,
    tenant_col => 'tenant_id', writable => true, version_col => 'updated_at',
    publication => 'pub_orders', create_publication => true, dry_run => false);
```

`create_publication` is opt-in for the same reason `allow_physical_deletes` is: without
it, `publication => 'pub_odrers'` would manufacture a second publication, silently, and
the typo would show up as a bridge that replicates one table and nothing else. Unknown
name + no opt-in = a raise naming both ways out.

The bridge then runs `--pub pub_orders --slot slot_orders`. One bridge per database: a second one is not a
supported setup ([DEPLOYMENT](DEPLOYMENT.md#one-bridge-per-database)).

### 1.3 PostgreSQL: what the schema must satisfy

A table is **readable** as it is. Being **writable** from the edge, or **tenant-scoped**,
constrains it:

| requirement | why | if missing |
| --- | --- | --- |
| primary key | rows must be identifiable; DELETE is otherwise ambiguous | table refused outright |
| key is `uuid`, minted by the client | a `bigserial` cannot be minted offline — two clients pick the same id and one row is silently overwritten | delayed duplicate-key collisions |
| version column that changes on every write | last-write-wins compares it | every mutation fails `NoVersionColumn` |
| tiebreak column (the catalogue's `tiebreak_col`), if equal versions are possible | equal versions are otherwise **refused**, so two replicas holding different rows refuse each other forever | silent permanent divergence, no error anywhere |
| `timestamptz`, not `timestamp` | naive columns record no zone; a client writing local time wins or loses on its offset, silently | wrong write wins, no error |
| tombstone column (soft delete) | an offline client's queued edit is overruled instead of resurrecting the row | deletes are physical; offline edits resurrect rows |
| every `NOT NULL` column has a `DEFAULT`, or the client sends it | the schema descriptor carries no nullability | writes fail; the client learns only from the rejection |
| ✅ tenant column inside the **replica identity** | a DELETE carries only the replica identity — a tenant outside it means deletes cannot be routed | ✅ preflight refuses the table (`tenant_not_in_replica_identity`) |

Enable the table with `zebridge_enable(..., tenant_col => 'tenant_id')`, read-only or
writable — **not** the raw SQL directly. Its scoping call (`zebridge_scope_writes_by_tenant`,
§1.2, or `zebridge_scope_reads_by_tenant` for a read-only table) performs exactly this fix,
through `zebridge_tenant_replica_identity`, when the tenant column isn't already covered
(`CREATE UNIQUE INDEX ... (tenant_id, <pk>)`, `ALTER TABLE ... REPLICA IDENTITY USING INDEX
...`, no primary-key change needed), idempotently, but also enables RLS and installs the
scoping policies in the same call — the part a hand-written version of just the index
and identity statements leaves silently missing. That composition is the whole reason this
is a function and not a snippet: the two-statement fix alone was tried and left a table with
correct CDC routing and an entirely unscoped write path.

⚠️ Dropping that index drops the replica identity with it, and `UPDATE`/`DELETE` then fail
with an error naming something else entirely.

**Timestamps are `timestamptz`, and the rule is mechanical.** Version columns travel
in [PROTOCOL §7.3](PROTOCOL.md#73-the-version-value)'s UTC wire format and are compared and clamped as absolute instants; a naive
`timestamp` lets two writers in different zones disagree about which write is newer,
silently, per row. `zebridge_timestamp_guard` (an event trigger, same pattern as the
publication guard) refuses any `CREATE TABLE`/`ALTER TABLE` in `public` that
introduces a `timestamp without time zone` column — the migration fails whole, inside
its own transaction. `zebridge_is_internal_table` names are exempt (Ecto's
`schema_migrations` is naive by design). A deliberate exception is a DBA act:

```sql
ALTER EVENT TRIGGER zebridge_timestamp_guard_t DISABLE;  -- migrate, then ENABLE
```

**An additive migration works with the apps already installed, and the rule is mechanical.** An installed app does not name a column added after it, so a column that is `NOT NULL` without a default refuses every one of its inserts. On a table devices write to, `zebridge_additive_guard` refuses that inside the migration's own transaction: at `ADD COLUMN`, at a later `SET NOT NULL`, and at `DROP DEFAULT`. Give the column a default, or leave it nullable. Primary keys and the tenant column are not concerned. Dropping or renaming a column only warns: it needs a new app, and a write that still names the column is refused. A deliberate exception:

```sql
ALTER EVENT TRIGGER zebridge_additive_guard_t DISABLE;  -- migrate, then ENABLE
```

### 1.4 PostgreSQL: after every migration

1. **Open new tables explicitly** — the full sequence for the shape the table needs (§1.2:
   readable, writable, or tenant-scoped). A bare publication add is refused, which is the
   reminder for the *publication* half — nothing equivalent refuses a table that is
   writable with no guards, or tenant-routed with no RLS, which is why the next step
   matters as much as this one.
2. **Re-run both audits** — `SELECT * FROM zebridge_audit_publications();` (is anything
   published without being scoped?) and `SELECT * FROM zebridge_audit_write_guards();` (is
   anything writable without the version/tombstone/tenant triggers it claims to have?). The
   first catches an unscoped read path; the second a table with correct CDC routing and no
   write guards, which reports clean on the first and not on the second.
3. **Optional: re-`CLUSTER` tenant-scoped tables.** Locality decays: new rows land wherever there
   is space, so tenants interleave again. ✅ Measured on 200k rows / 20 tenants: one
   tenant's chain build read **6,250 blocks** interleaved versus **313** after
   `CLUSTER t USING t_zb_ri` — the difference between N tenants costing N table scans
   and costing one. `CLUSTER` takes an `ACCESS EXCLUSIVE` lock and is not maintained;
   partitioning by tenant gives the same locality permanently.
4. **Check preflight at the next boot.** It reports grants that the schema cannot honour,
   version columns that are naive, and tenant columns outside the replica identity.
5. **No restart.** There is nothing to transcribe: the `zebridge_enable(...)` migration
   already wrote the table's `zebridge_catalogue` row (tenant column or public reason,
   version/tombstone/tiebreak columns), and `zebridge_catalogue` rides the publication —
   so a running bridge sees that row arrive and reloads the catalogue at the
   transaction's COMMIT. ✅ Measured: a table enabled against a bridge that was never
   restarted went from unbound to routed in one transaction. There is no env override:
   the guards are built from the same row, so the bridge cannot disagree with them.
6. **NATS: nothing by hand.** A tenant-scoped table is already covered by the tenant's
   existing `cdc.<tenant>.>` grant. A public table gets its own named subject
   (`cdc.<table>.>`), not a wildcard — and the catalogue reload of step 5 is what binds
   it: the bridge sets `CDC_PUBLIC`'s subject list authoritatively from the catalogue's
   public tables, at boot and again at every catalogue commit. ✅ Measured on one bridge
   process: 11 subjects → 12 on `zebridge_enable`, back to 11 when the catalogue row was
   deleted. A `DROP TABLE` alone does NOT unbind the subject; the catalogue row outlives
   the table on purpose, and deleting it is what clears the subject (MIGRATIONS.md,
   "Swapping one dataset for another"). The seeding side needs nothing extra: the
   producer derives its table set from the publication and writes public tables under
   the open tenant's manifests.

### 1.4b One bridge, one NATS, one table each — and columns are all or nothing

Four rules decide what a table can and cannot hide. They come from how PostgreSQL
publications, the bridge and NATS fit together, not from policy, so there is no
configuration that gets around them.

1. **A tenant cannot be assigned to a bridge.** A bridge discovers its tenants from the
   rows it sees and creates a stream per tenant it meets, and `zebridge_user_tenants` is
   database-wide, not per bridge.
2. **A table is published by at most one bridge.** A publication column list is the
   only way to leave columns out, and PostgreSQL refuses one slot that follows two
   publications naming the same table with different lists (`cannot use different
   column lists for table … in different publications`, pgoutput's own check). So a
   second list for a table can only belong to another slot, another bridge, and rule 1
   says there is not one. The bridge's descriptors, chain and audit read the column
   list of the bridge's own publication (`--pub`); another publication naming the
   table does not narrow them.
3. **A bridge is all or nothing on a table's columns.** A column list hides a column
   from every tenant and every principal the bridge serves; there is no per-principal
   projection. The write path enforces the same list: a client write naming a column
   left out is refused as `UnknownColumn`.
4. **A column with a narrower audience is a migration, not a setting.** Move it into
   its own table keyed by the same id, under the tenant that decides who reads it — a
   field inside a `jsonb` included. Grants, RLS, tombstones and versions then apply to
   it as to any table, and the client joins. `zebridge_enable` keeps `tsvector`,
   `tsquery`, `xml` and range columns out of every list by default; the caller's
   `columns` leaves out more. A column list must cover the replica identity — the key
   and, for a tenant-scoped table, the tenant column — or PostgreSQL refuses every
   UPDATE on the table, for everyone.

Two bridges on one database are not a supported setup ([DEPLOYMENT](DEPLOYMENT.md#one-bridge-per-database)).
A table in two publications, during a staged migration for instance, has one sharp edge. The row-width
guard bakes `MIN(max_row_bytes)` across **every instance whose publication carries
that table**, so the bridge with the smallest `BASE_BUF` sets the write ceiling for
all writers of that table, including those who only talk to the wider feed. It is
retroactive in one direction: rows already stored above the new ceiling remain
valid in PostgreSQL and on the wider feed, but the narrow bridge cannot encode them,
so it quarantines the table on its own feed (boot preflight, or
`suspendForRowTooLarge` on the next touch) while the other bridge carries on — a
partial, per-feed outage, correct but silent about its cause. `zebridge_enable`
returns a `WARNING` row when the table is already in another publication, and
`bridge --diagnose` reports instances that disagree on the budget. Keep their
`BASE_BUF` equal, or keep the publications disjoint. Column lists do not soften
this: the guard is per table, not per projection.

### 1.5 PostgreSQL: maintenance — tombstone GC, and why

A soft delete leaves the row with its tombstone set so a late edit from an offline client
is overruled rather than resurrecting it. Tombstones must eventually be reaped, and
`GC_THRESHOLD_MS` is therefore **the maximum offline window this deployment supports**: a
client offline longer than that can resurrect a row, because the tombstone that would have
overruled it is gone.

The sweeper (`zig-out/bin/bridge_sweeper`) runs as `bridge_writer`, never as the admin — a
process that deletes rows must not be able to delete anything it likes.

**With RLS enabled, the sweeper is a principal like any writer.** It acts as `zb_sweeper`
(`SWEEPER_PRINCIPAL`), bounded by `zebridge_user_tenants`: a trigger maps it to every
tenant as tenants appear (`zebridge_sweeper_autogrant_t`), and
`zebridge_audit_sweeper()` lists the tenants it cannot reap. A read-only table that keeps
tombstones gets two policies from `zebridge_enable`, `zb_sweeper_read` and
`zb_sweeper_reap`. Forgetting the mapping fails closed: the sweeper reaps nothing there,
and the audit says so.

⚠️ **The two failure directions are not symmetric.** Reaping too *little* grows the table:
annoying and obvious. Reaping too *early* removes the tombstone protecting a client that is
still inside its allowed offline window — nothing errors, and a deleted row comes back
weeks later. That asymmetry is why the cutoff is computed by `now()` on the **server**: a
sweeper whose host clock ran fast would reap early, which is the direction that loses data.
A clock running slow only delays the sweep, which costs disk and nothing else.

✅ The sweep set is derived from `zebridge_catalogue.tombstone_col`, read on the sweeper's
own writer connection — the same table the bridge reads — so the two cannot disagree about
which column is the tombstone. A table with no
tombstone is not swept: its deletes are physical and there is nothing to reap.

```
GC: sweeping test_types on tombstone column 'deleted_at'
GC: reaped 1 tombstone(s) from test_types older than 3600000ms
```

✅ Verified against real rows: a 2-hour-old tombstone reaped, a 1-minute-old one kept, a
live row untouched — so the threshold boundary holds, not just the delete.

⚠️ The session is pinned to `UTC`, so a naive tombstone column is read as UTC rather than
in the server's default zone.

### 1.6 NATS: credentials and permissions

One credential per role, each with only what the role needs:

| | credential | permissions |
| --- | --- | --- |
| the bridge | a creds file under the account's **service** signing key (`NATS_CREDS`, in `.env.nats`); `NATS_BRIDGE_NKEY_SEED` on a server without operator mode | `publish: >`, `subscribe: >` — it is the trusted writer and already holds replication rights |
| a client | a JWT minted by `/enroll` under the **client** signing key (`ZB_SIGNING_SEED`, in `.env.nats`), and the device's own key | allow-listed to its own subtree, **its reply inbox included** (`_INBOX.<principal>.>`) |
| a responder | JWT under the account's **responder** signing key, tagged with the tenants it serves | a client's read side, plus `subscribe: query.<tenant>.>` for its tenants, `publish: _INBOX.>` for the replies, and create/write on `OBJ_res-<tenant>` for answers too large to send inline; it also reads its tenants' sensor readings (`READINGS_<tenant>`) and their archive manifests, by exact key — no mutations, no heartbeat key, no asking |
| an archiver | JWT under the account's **archiver** signing key, tagged with one tenant | reads that tenant's readings stream `READINGS_<tenant>` and writes that tenant's manifests `$KV.time_manifests.<tenant>.>` — nothing else: no other tenant, no CDC, no queries, no stream admin |
| a sensor | bearer JWT under the account's **sensor** signing key, tagged with one tenant | publishes `sensors.<tenant>.<its own name>.>` and nothing else; subscribing is denied |
| a leaf node's link | account-signed JWT, LEAFNODE-only | explicit tenant list plus public data, reserved `<leaf>.<device>` namespace, scoped query replies and permitted seed replication; separate loopback keeper administers local caches |

**A responder answers, it never writes.** A service that answers `query.<tenant>.<name>`
from a replica (PROTOCOL §2) holds a responder credential, not the bridge's: it follows
the same streams a client follows, subscribes the query subjects of the tenants in its
tags, and publishes to inboxes. The write side is absent from its template, so a
compromised service cannot reach PostgreSQL through the bridge, and a client credential
is refused a `query.>` subscription, so nobody can pose as a service. Both are measured.
Minted by `scripts/native/jwt-bootstrap.sh` (nsc) or, in the stack the
bridge generated, by `bridge --mint-responder --store operator.store`, offline: the
responder signing seed is never on the bridge host.

**A sensor publishes, it never reads.** A sensor cannot sign the server's nonce over MQTT,
so its JWT is a **bearer** token: over MQTT it is the password, any user name. Whoever holds
it is that sensor, which is why its template holds so little: publish to
`sensors.<tenant>.<its name>.>`, so it cannot pose as another sensor or write for another
tenant, and subscribe to nothing. A leaked sensor token can add false readings for one
sensor; it cannot read anything or reach PostgreSQL. `bridge --revoke --key` cuts it off
like any user. ⚠️ The template **denies** subscriptions outright: in NATS, an empty
subscribe section is not "nothing", it is no limit at all. Measured: with an empty one, a
sensor token received every tenant's CDC, queries and inboxes.

**An archiver writes one thing.** It reads one tenant's readings and moves that tenant's
archive manifest, nothing more. Readings live in one stream per tenant, `READINGS_<tenant>`,
like CDC: the stream name is what a grant can check. A single shared stream would leave the
tenant only in a consumer's filter, inside the request body where no grant looks, and its
stream info could list every tenant's sensors. For the same reason the archiver and the
responder read a manifest by direct get of its exact key, never by binding the bucket,
which would ask for the bucket's stream info and could list every tenant's keys.

✅ Verified on a stack made by `--init-nats operator` (`scripts/scenarios/readings_roles.py`):
a sensor publishes its own readings over NATS and MQTT and receives nothing on five
subscriptions from `sensors.>` to `>`; an archiver reads its tenant's stream, writes its
manifest, and is refused another tenant's stream and manifest, and stream create and delete;
a responder reads both and cannot write the manifest; the archiver and responder programs
of examples/16-archive run with these credentials alone.

**A leaf link is an explicit trust boundary.** Mint it with `bridge --mint-leaf --name lf-leaf1 --tenant acme [--mirror] --store operator.store`. It accepts LEAFNODE connections only and carries the configured tenants plus public data, with principals reserved under `lf-leaf1.<device>`. Leaf ids carry the grammar's `lf-` prefix and no other principal may, so no plain principal's wildcard grants cover a leaf's devices. It cannot administer hub snapshot streams or consume shared manifests without tenant filtering. Literal result-object creation remains available for authorized responders. A distinct loopback-only `--keeper` identity (same leaf name/tenants) administers local caches. PostgreSQL registration guards enforce namespace memberships and invitations. A compromised leaf can act within that authorized scope; do not place unrestricted hub client/service credentials on it. [Leaf nodes](LEAF_NODES.md) describes the full grants, query transport staging and migration.

**The reply inbox is a read boundary.** JetStream does not deliver a pulled message, a
KV answer or an object chunk on the subject the reader filtered on: it delivers to the
reader's **inbox**, and the subject allow-list is never consulted for that delivery. So
while every principal shared the default `_INBOX.` space, a credential that could
subscribe to `_INBOX.>` could read what every other principal was being handed — measured
on the dev stack, a client credential capturing the bridge's own pull deliveries. Each
principal is therefore granted `_INBOX.{{name()}}.>` and nothing wider, and every client
sets its inbox prefix to `_INBOX.<principal>` so its own replies land inside that grant
(libzb, zb-client-ts, the scenario helpers, the reference services). A client that keeps
the default prefix does not leak — it stops receiving, loudly.

✅ `scripts/scenarios/inbox_sniff.py` — the shared space refused, another principal's
subtree refused, its own kept, and a JetStream reply still arriving. ⚠️ The test stack's `zbdoctor`
credential keeps the wide subscription: an operator credential, in the same class as the
bridge's `>`, not a client. In production, `bridge --diagnose` does its checks.

**The transport.** The bridge dials `nats://` (plain TCP) or `tls://`. With `tls://` it
verifies the server certificate against `NATS_TLS_CA`, or the system trust store when that
is unset, presents a client certificate when `NATS_TLS_CERT` and `NATS_TLS_KEY` are set,
and checks the certificate against `NATS_TLS_SERVER_NAME` when it dials another name (a
public certificate, dialed on 127.0.0.1). A nats-server client port with TLS refuses
plaintext from every client, so when that port also serves phones the bridge uses
`tls://` too. On a colocated broker TLS costs about 4 % per acknowledged publish at event
size and leaves the burst rate unchanged (`scripts/scenarios/tls_cost.py`,
`scripts/scenarios/burst_tls.py`).

**The permission block is what makes the protocol true.** PROTOCOL.md §7.1 says a
principal is trustworthy because NATS authorises subjects. Delete the permissions and the
principal becomes a self-asserted string; the bridge cannot tell the difference and does
not try.

✅ `examples/05-tables/web-consumer/zb-probe.mjs` replays the client's startup against the real allow-list
and prints ok/FAIL per step — it is how the missing `$JS.API.INFO` and `CONSUMER.INFO.*`
grants were found. The refusals (`mutation.bob.…`, `cdc.>`, `$KV.>`, `MUTATIONS`, `INIT`
purge, `mutation_ack.bob.>`, forging a verdict) are tested by hand.

⚠️ **JetStream denials surface as client timeouts, not errors.** The server drops the
denied `$JS.API.…` publish and the caller waits out its own deadline. A too-narrow
allow-list looks like a hung broker. A wrong JetStream domain looks the same: a client
asking `$JS.<other>.API.…` on a hub whose domain is `hub` gets a `503` with the subject
in `Nats-Subject`, and nothing else — check `NATS_JS_DOMAIN` and the `js_domain` the
client was enrolled with before suspecting the allow-list.

A browser holds no shared secret: it enrolls once with an invite, keeps its own key, and
renews its JWT with it (§2.4).

### 1.7 NATS: the subject invariant

> `<stream>.<identity>.<everything that can vary>`

The identity goes **immediately after the stream prefix**. Not for obscurity — a client can
name any subject and still be refused — but so that **one grant stays correct as the schema
changes**. `cdc.acme.>` covers every table, operation and suffix, including ones that do not
exist yet.

With the identity *last*, batching appends a suffix (`.batch`) and turns a four-token
subject into a five-token one that no tenant grant matches, so a tenant's rows would
stop under heavy load only. With it first, `cdc.acme.>` matches the single and the
batched event alike. ⚠️ **No scenario file**: the reproduction needs a burst large
enough to batch.

Held by `mutation.<principal>.…`, `mutation_ack.<principal>.…`, `cdc.<tenant>.…`, the
tenant-keyed generation names (`$KV.generations.<tenant>.<table>`, `gen-<tenant>`), and
`$KV.tenants.<principal>` alike — one invariant, applied everywhere a name carries an
identity to grant against.

⚠️ **A key-scoped grant holds only if neither a consumer nor STREAM.INFO is granted on the same stream.** A
consumer reads its whole stream, whatever the keys: with `CONSUMER.CREATE.KV_generations.>`
granted beside the tenant-scoped direct gets, any client listed and watched every
tenant's generation manifests (tenant names, table names, when each last
wrote). Manifests, the tenants key and stored verdicts are therefore read by DIRECT GET
of an exact key only, and no client template grants a consumer — or STREAM.INFO, whose
`subjects_filter` sits in the request body where no grant reaches and lists every key
(164 principal names, measured) — on `KV_generations`, `KV_tenants` or `VERDICTS`. The
clients bind those buckets without asking (nats.js `Kvm.open`, nats.zig `kvBind`).

⚠️ **Values interpolated into subjects are validated** (`utils.isSubjectToken`). A tenant
value is row data and can contain anything: a dot splits the token and the row vanishes
from its own tenant's feed while still existing in PostgreSQL — divergence no later event
can repair. ✅ Such rows are quarantined to `.unrouted`, never published bare —
`src/utils.zig` (6 unit tests on the validator) plus a live run inserting `evil.acme`, `*`
and `a b`, all three quarantined.

---

### 1.8 The row-width budget: every size guard, one table

The change feed packs each row into a fixed `2^BASE_BUF` buffer (default 4 KB, `BASE_BUF=12`);
NATS accepts up to `max_payload` (1 MB). Between the two sits every row a writer can
legally create and the feed cannot carry. These are the checks that close that gap,
by location and path. Consequences: **warning** — logged, flow continues;
**reject** — atomic refusal charged to the writer (verdict for an edge write, plain
ERROR for psql; nothing commits); **quarantine** — the table is suspended,
frozen-and-valid for every reader, lifted only by a bridge restart whose preflight
re-proves the cause is gone.

| where | CDC path | generation path |
| --- | --- | --- |
| **PostgreSQL** (the row, any writer) | `zebridge_width_guard` trigger — installed by `zebridge_enable`, unbounded columns only, budget baked into the trigger as a literal, re-derived at every bridge boot from `zebridge_limits` (one row per instance) as MIN over the instances carrying the table: row width ≥ budget → **reject** (SQLSTATE 23514, in the writer's own transaction) — ✅ `widthguard.py` (both doors, atomicity, ceiling-not-tax) | *the same trigger* — it guards the row, not the path — ✅ same |
| **bridge ingress** (mutation listener) | payload ≥ event buffer → **reject** (`RowTooLargeToReplicate`, dead-lettered on first delivery, verdict). A deliberate lower bound: the CDC event is always larger than the payload, so nothing legitimate is refused — ✅ `rowsize.py` (incl. the published `max_row_bytes`) | — (generations are read-path; there is no ingress) |
| **bridge egress** | boot preflight (stored rows + column defaults vs buffer) → **quarantine** before a byte streams — ✅ `legacybait.py` (re-derived every boot, and the readmission after repair); decode-time slot overflow → **quarantine** (`suspendForRowTooLarge`: ACK past, suspension published) — ✅ `legacybait.py` (log + `"suspended":true` in `$KV.schemas`); | widest row, measured free in the producer's encode loop, ≥ event buffer → **warning** on every build (chains carry it; CDC will suspend on its next touch) — the detector for rows that predate the trigger — ✅ `legacybait.py` (warns on the first build over planted bait). Object chunking (nats.zig, 128 KB) means no wire limit exists on this path to check |
| **NATS broker** | any single message > `max_payload` → publish refused — the floor under `BASE_BUF`'s ceiling (2^20 = 1 MB). Broker contract, not bridge code — no scenario, by design | chunk messages are 128 KB by construction; the broker limit is unreachable |

Two properties to read off the matrix. Down the CDC column, consequences soften as
checks move earlier: quarantine remains only where a row got past every reject —
the reject rows exist to starve the quarantine row. And the generation column's
near-emptiness is earned, not missing: the trigger covers its writes, chunking
dissolves its wire limit, and only the legacy detector remains.

The budget is **not** maintained by hand. Each bridge registers its own
`2^BASE_BUF` at boot — `zebridge_register_limits(slot, publication, bytes)`, one
row per INSTANCE, keyed by slot — so the trigger's ceiling is always the buffer the
narrowest instance carrying that table actually runs with.

Three properties fall out of the shape:

* **per instance, not per database.** `BASE_BUF` is a per-process setting, so two
  bridges may legitimately carry different ceilings. The trigger takes `MIN` over
  the instances that carry the table — a row must fit the narrowest of them.
* **self-cleaning.** A retired bridge's rows are the ones whose `slot` is gone
  from `pg_replication_slots`; the next boot of any bridge deletes them, so a
  decommissioned instance stops constraining everyone else.
* **the reader gains no write privilege.** The registrar is SECURITY DEFINER and
  the reader holds only `EXECUTE` on it, so a read-only deployment registers its
  budget while `bridge_reader` keeps SELECT + REPLICATION and no table writes.

Every cell above names the scenario that exercises it — a check the table cites
but nothing runs is prose, and the untested cells were found exactly that way.

## Part 2 — The consumer

### 2.1 Invariants — break these and nothing protects you

1. **Never take identity from a payload.** It is the second token of the subject, vouched
   for by the broker. A `principal` field in a body is a claim, not an identity.
2. **Never write to a synced table.** Only the CDC applier writes there. Optimistic writes
   belong in a separate table joined by a view — otherwise unconfirmed state becomes
   indistinguishable from confirmed state, silently.
3. **Mint the primary key yourself**, as a `uuid` (v7 sorts by creation time). It is also
   your correlation token: the echo of your own write carries the key you chose.
4. **Send `version` exactly as CDC renders it** — `2026-08-18T04:57:10.827000Z` for
   `timestamptz`, the same without `Z` for `timestamp`. ⚠️ Migrating the column changes the
   wire format of every value in it, and PostgreSQL parses both, so nothing fails while
   your comparisons quietly stop agreeing with the feed.
5. **Treat a reply as a verdict, not as data.** State always arrives through CDC.
6. **Always set `Nats-Msg-Id`, and keep it stable across retries.** A write without a valid one is never executed: admission refuses it before queueing; in direct mode, JetStream may already have acknowledged storing it, and the bridge refuses execution instead. It must be 1 to 512 bytes with no `.`, `*`, `>` and no ASCII control or space byte; an ID starting with `zb1-` must be `zb1-t<epoch-ms>-<rest>` (PROTOCOL.md §7.2).

### 2.2 The workflow

```
connect            credential = identity; the tenant comes from the JWT's tenant tags or a
                   per-principal KV entry — never from user code
seed               apply the generation chain, then follow CDC from the manifest's cutoff
steady state       apply CDC with INSERT … ON CONFLICT(pk) DO UPDATE — idempotent, so a
                   replayed or redelivered event converges
write              publish mutation.<principal>.<table>.<op>; wait for the PubAck
confirm            the CDC echo carries your key — that is success. A verdict on
                   mutation_ack.<principal>.<msg_id> means failure. Neither within ~10s
                   means unconfirmed
```

### 2.3 Risks

| risk | what happens | what to do |
| --- | --- | --- |
| **write refused** | ✅ verdict: `rejected` (permanent — do not resend; PostgreSQL's `sqlstate` and `detail` when it refused) or `failed` (retry budget exhausted) | branch on `status`, then on `sqlstate` |
| **write lost** | no echo, no verdict — the bridge died before reporting | timeout, then retry; `Nats-Msg-Id` makes it idempotent |
| **stale write** | LWW refused it: verdict `stale` | the libraries rebase it when the winner changed other columns, or report it `lost`; the winner arrives via CDC. Do not hand-revert |
| **history aged out** | the CDC stream pruned past your position | compare your `seq` against the stream's `first_seq`; re-seed from the chain |
| **offline too long** | your tombstone was reaped; a queued edit resurrects a deleted row | check the GC watermark before flushing |
| **PubAck ≠ applied** | the row can still be refused by PostgreSQL afterwards | a PubAck means "the bridge will see this", never "this was written" |

### 2.4 The NATS identity: scoped signing keys

`bridge --init-nats operator` builds the account with five scoped signing keys, one per
role: **client**, **responder**, **service**, **archiver** and **sensor**. Each holds a permission template derived
from the grammar. A device's JWT is minted by `/enroll` under the client key; its
template grants, among other subjects:

```text
publish    mutation.{{name()}}.>        its own writes only
subscribe  cdc.{{tag(tenant)}}.>        its tenants' changes
subscribe  _INBOX.{{name()}}.>          its own replies
```

`{{name()}}` becomes the principal and `{{tag(tenant)}}` each of its tenants when the device
connects, so adding a user or a tenant changes no server config. Two properties matter more
than the convenience:

* permissions come from the **signing key's template**, not from the user JWT: a
  compromised minting service can name a user but cannot widen what that user may do;
* the JWT **expires**, so a leaked token has a bounded window.
* each tenant is **one tag**: the name and tags come from the database and the key from the request, and the bridge escapes every string it writes into the claims, so a tenant or principal holding `"` cannot add a second `tenant:` tag (which `{{tag(tenant)}}` would expand into another tenant's grants). `/enroll` accepts only a user key that decodes (base32, checksum, `U` prefix), before it spends the invite.

A leaked `ZB_SIGNING_SEED` can mint a token for any principal: replace the key with
`bridge --init-nats --rotate-client-key` ([DEPLOYMENT, The NATS identity](DEPLOYMENT.md#the-nats-identity)).

---

## Revocation — the three clocks

Revoking a principal is one act with three different effect times, because three
different systems enforce three different halves of the identity. Stated as a ladder,
tightest to loosest:

| door | closes | enforced by |
| --- | --- | --- |
| **writes** | **immediately, mid-session** | the tombstone guard and RLS read `zebridge_user_tenants` live, per mutation — the revoked principal's very next write is refused, connection untouched |
| **tenant resolution** | **at the next connect** | the mapping DELETE rides the WAL and the running bridge purges `$KV.tenants.<principal>`; `resolveTenant()` then reads "no mapping", the same state a principal that never existed has |
| **reads** | **at JWT expiry** | the CDC grants are baked into the token and NATS authorizes from the signature alone — no table, bucket, or bridge is consulted. The TTL set at mint (`ENROLL_JWT_TTL_SECONDS`) IS the read-side revocation |

The operator command is `ADMIN_DATABASE_URL=postgres://… bridge --revoke <principal>`:
it deletes the mapping AND the principal's **unused invites** (an unredeemed invite is
a re-enrollment ticket — one GET and the principal is back with a fresh token), and
narrates the ladder above in its output. It also marks the principal's device keys revoked
in `zebridge_principal_keys`, so `/renew` refuses them; with `--purge`, the devices delete
their local replica and identity when they hear of it. `ADMIN_DATABASE_URL` is passed for the
invocation only, never stored in `.env.bridge` — the capability is non-ambient; a
machine holding the bridge's env cannot revoke anyone. The command needs no NATS
access: it is a pure PostgreSQL client, and the running bridge performs the KV purge
when the delete reaches it through the publication.

When the read window closes, it closes **audibly**: the server tears the session down
with `-ERR 'User Authentication Expired'`, a reconnect with the dead token is refused,
and the client surfaces a NAMED auth error (`AuthorizationViolation` /
`AuthExpired`) rather than a generic disconnect — an application knows to re-enroll,
nothing retries silently forever.

The **hard read kill** — cutting reads NOW instead of waiting for expiry — is wired:
there is no per-JWT revoke command anywhere in NATS; the mechanism is a `revocations`
map ({user_pubkey: timestamp}) INSIDE the account JWT, operator-signed and pushed to
the resolver. `bridge --revoke` escalates to it automatically when the credentials
allow: given `OPERATOR_SEED` and `--conf /path/to/nats-server.conf` (both for the
invocation — the operator seed stays offline otherwise), it merges the map the account
JWT already carries with every key `zebridge_principal_keys.revoked_at` marks, a key
keeping its latest time, re-signs the account JWT, splices the conf in place, and tells
you to reload. The map only grows: revoking B can never un-revoke A, nor a key revoked by
`--key`. On the reload the live session is KICKED and a
reconnect with the dead token is refused. /enroll records every key at the door
(`zebridge_principal_keys`, same transaction as the redemption) precisely so this map
can always be built. **Every member of a cluster:** the conf alone is one server's copy.
Given `SYS_SEED` (from `operator.store`) and every member in `NATS_URL`, the command also
sends the new account JWT on `$SYS.REQ.CLAIMS.UPDATE`, as a system-account user it makes
for five minutes, and reports how many servers stored it; there is nothing to reload. Each
server keeps the newest account JWT it has seen (the generated conf's full resolver, its
directory `nats-data/jwt`), so a member that was down takes it from the others within two
minutes of being back, a restart keeps it, and an older JWT sent later is refused. A member
that refuses it is a 🔴; one that did not answer is a warning. A later `--revoke`, `--update`
or `--rotate-client-key` builds on the newest JWT this machine holds, so a revocation sent
from another member is never dropped (`scripts/scenarios/revoke_cluster.py`).
Without the operator seed at hand, the command does everything
DB-reachable and prints how to escalate — partial is a fallback dictated by the
credentials present, never a choice. The TTL remains the passive bound: size
`ENROLL_JWT_TTL_SECONDS` to the exposure you tolerate between revocation and reload.

**Identities minted offline are revoked by key.** `--mint-responder` and `--mint-leaf`
run where `operator.store` lives, with no database: their keys are in no table, and
`--revoke <principal>` finds nothing to revoke. Each mint prints the identity's user key;
file it with the creds. `OPERATOR_SEED=… ZB_ACCOUNT_PUB=… bridge --revoke --key U… --conf
nats-server.conf` adds that key to the account JWT's revocations, and is also the answer
to a creds file known to have leaked. NATS refuses the JWTs issued up to the revocation,
not after it: a minted identity never gets another, but an enrolled device would renew.
For an enrolled device's key, pass `ADMIN_DATABASE_URL` as well: the key is then also
marked in `zebridge_principal_keys`, and `/renew` refuses it. A leaf node checks the devices
against its own verified account JWT. Both deployment paths automatically refresh it from the hub's public HTTPS `/nats-account` feed under a pinned operator, and pause NATS after five minutes without verified refresh. Preserve the persistent trust state so restarting cannot discard revocations.

Two corollaries reviewers keep re-deriving, pinned here:
- **restarting nats-server is not a revocation event — it is the opposite.** The
  restart disconnects everyone, and every unexpired user JWT reconnects cleanly: the
  token is self-contained, and the reload only re-reads the ACCOUNT JWT (signing
  keys, not users). Restarting to flush a revoked reader does nothing but reset the
  clock it was already racing.
- **the enroll door is closed to a revoked principal.** /enroll is gated by the
  invite code alone — the principal comes OUT of the redeemed invite row, and the
  mapping insert is a consequence, not a precondition — and `bridge --revoke` voids
  the unused invites. No code, no door. And `/enroll` refuses any invite for a principal
  with a revoked key: the name is never issued again.

---

## What is not protected

Stated plainly, because half of what was found while building this was assumed rather than
written down.

* **A stolen credential** — full access to that identity. No subject grammar helps.
Production deployments enable a separate admission service (`MUTATION_ADMISSION=1`). It forwards the unchanged public mutation message onto one private durable subject per validated principal, rebuilds trusted routing headers and namespaces deduplication IDs. The original client receives JetStream's own durable PubAck. All tables and operations share that principal's count/byte budget; the default effective count is 1,016 (configured 5,000, capped by 64 MiB divided by message ceiling plus overhead). The stream has a 1 GiB total ceiling and no age expiry for accepted writes. A full global budget still affects everyone; this is bounded storage and fairer service, not denial-of-service immunity. Legacy direct capture limits each route separately. Production rate buckets delay excess work; development defaults leave them off. Refused requests still consume network/server work, and persistent abuse requires credential revocation. Existing streams require the explicit empty-queue migration in [Operations](OPERATIONS.md#mutation-admission-cutover).

The receipt completion guard is enabled by default in builds and fresh SQL installs. Executed writes and permanent SQL refusals get durable outcomes under the principal and original message ID, fingerprinting the exact route and payload bytes. Transaction-scoped locks serialize concurrent retries; completed receipts and writes commit together, and a database completion guard refuses an early commit that skipped receipts. Receipt tables, partitions and guards stay in `zebridge_private`, outside client grants and public replication. The default retry horizon is 180 days; an expired ID without a receipt is never executed and requires authoritative client reconciliation. A reused ID with different bytes also requires reconciliation. This protects transactional effects across retries beyond JetStream's deduplication window, not nontransactional external effects. Existing guard settings, retention and retry minimum survive SQL upgrades and checkpoints; enabling the guard on a previously disabled database is an explicit, one-way administrator migration. Disabling the guard with `-Dreceipt-guard=false` removes the early-commit protection. See [Protocol §7.4b](PROTOCOL.md#74b-the-reply-channel--mutation_ackprincipalmsg_id-) and [Operations](OPERATIONS.md#upgrading-mutation-receipts).

Restricted leaf links are LEAFNODE-only and allow explicit tenants, public data and a reserved `<leaf>.<device>` principal namespace. Separate loopback-only keepers manage local seed caches. PostgreSQL registration guards prevent assigning that namespace to other tenants. Both deployment paths verify a pinned-operator public account feed and pause leaf NATS after five minutes without verified refresh. A leaf remains trusted within its authorized namespace; shared-account bearer credentials are not end-to-end device signatures. See [Leaf nodes](LEAF_NODES.md) for client staging, key retirement and cache migration.
* **A publisher bug** 🚧 — NATS enforces who may *subscribe*; nothing verifies the bridge tagged a row with the right tenant. That is the cost of one bridge serving many tenants.
A publication and slot per tenant moves that guarantee back into PostgreSQL.
* **Reads** — public tables are read by every principal; a tenant's tables only by that tenant's principals. Tenant routing is ✅ built for CDC and for the per-tenant generation buckets.
* **Secrecy inside a tenant** — the chain bucket and the CDC stream are per tenant, so every principal of a tenant can read every table the tenant is served. Restricting a table to some principals of one tenant is not a supported statement; the unit of read access is the tenant, and a narrower audience is a narrower tenant (rule 4 of §1.4b).
* **Schema metadata** — `$KV.schemas.<table>` is readable by every client: table names and column names, never row values. A deliberate trade; per-tenant schema copies would cost more than they protect.
* **Credentials in git** ⚠️ — `.env.bridge` and `.env.admin` are tracked, and contain
  `DATABASE_WRITER_URL`, `DATABASE_READER_URL` and the superuser password. They are `*_changeme`
  dev values today, but the *shape* is the exposure: rotating them later does not remove
  them from history.

  `DATABASE_WRITER_URL` is the one that matters most, because it is strictly more powerful
  than anything built on top of it. The tombstone sweeper is bounded four ways — tables by
  `GRANT`, rows by RLS, window by a compiled floor, and it only ever deletes rows already
  soft-deleted — while a holder of that URL can run

  ```sql
  DELETE FROM <table> WHERE deleted_at IS NOT NULL;   -- no threshold, no scoping, no floor
  ```

  in one line of `psql`. ⚠️ So gating the *sweeper* (a launch key, a signed authorisation)
  protects nothing: every guard it would add sits in the same env file as the credential
  that makes it unnecessary. The protection that counts is keeping the URL out of the
  repository and out of shells that do not need it.

  The NATS secrets sit in `.env.nats` (the bridge's creds path, `ZB_SIGNING_SEED`), and the
  operator and account seeds only in `operator.store`, kept offline. The database
  credentials deserve the same care.

* **The HTTP server** ⚠️ — it binds `127.0.0.1:27434` by default (`BRIDGE_BIND`, `BRIDGE_PORT`); `BRIDGE_BIND=0.0.0.0` exposes it to the network.

  | endpoint | exposure |
  | --- | --- |
  | `GET /metrics`, `/status`, `/health` | no authentication: table names, lag and throughput; cheap to serve |
  | `GET /grammar` | no authentication: the wire grammar (stream and subject names), the same for every client |
  | `GET /enroll`, `/renew` | gated: a one-time invite code, or a signature by a device key on record |

* **Read filtering by RLS** — RLS is evaluated for a *query*, and logical decoding runs no
  query. ✅ Measured: a policy returned 1 row to a `SELECT` and the WAL carried 2. Use a
  publication row filter for CDC; RLS bounds writes and the producer's content queries only.

---

## Why there are so many rules on the write path

Reading asks a client for about five rules; writing asks for most of `PROTOCOL.md`. The
asymmetry is not accidental and it is not complexity for its own sake: **every write rule
buys back something an ordinary database connection gives away free** — serialisation,
key allocation, exactly-once, a return value, session identity. A client writes across an
asynchronous broker with no transaction spanning it and no connection to answer on, so each
of those has to be reconstructed. PROTOCOL.md §7 opens with the full mapping.

The bill is opt-in: a deployment that never grants edge writes stays in the five-rule
world, and §7 does not apply to it. The rules arrive with the capability.

For the memory side of the same trade — a fixed pre-allocated ring, sized by two knobs that
multiply — see [OPERATIONS, Sizing the ring](OPERATIONS.md#sizing-the-ring).

## Where each claim is tested

⚠️ **Nine of the claims below have no automated test.** They were verified once, by hand,
against a live stack. That is weaker than it sounds: none of them re-runs after a reset, a
refactor, or a migration — and most of the defects found while building this were found by
*running* something, not by reading it.

| claim | where |
| --- | --- |
| grant vs schema disagreement; refusal reports SQLSTATE 42501 | ✅ `scripts/scenarios/writable.py` |
| a login granted `zebridge_inviter` creates invites and nothing else: no read, update or delete of `zebridge_invites`, no roster write; a revoked principal, a bad name or a lifetime over 30 days is refused and writes nothing | ✅ `scripts/scenarios/invite_cli.py` |
| a column list is the bridge's own publication's: a stray second publication with a narrower list does not shrink the descriptor, the chain or the audit; the tsvector never travels; the list refreshes after ADD COLUMN; a client cannot write a column left out | ✅ `scripts/scenarios/collist.py`; the one-slot-two-lists refusal checked by hand |
| a future-dated version is clamped to `now()` + tolerance, and the client is told what was stored | ✅ `scripts/scenarios/clamp.py` — asserts the cap, that the row unfreezes once the window passes, the verdict's wire format, and that a within-tolerance version is left untouched |
| an integer version cannot freeze a row: a fresh row stores at most 1, an update or a delete at most stored + 1, the verdict names the value stored; the tombstone takes `now()`; the classify probe casts by the column's type | ✅ `scripts/scenarios/intclamp.py` — 9 assertions across insert, upsert, UPDATE, DELETE, `stale` and `row_deleted` |
| every accepted write gets one definitive reply, and `stale` is distinguished from `row_deleted` | ✅ `scripts/scenarios/replies.py` — both zero-row outcomes produced deliberately, plus the first-write case that must not be mistaken for a grave |
| a writer that bypasses the bridge still stamps the version and still soft-deletes; the sweeper alone may reap | ✅ `scripts/scenarios/guards.py` — 6 assertions, including both halves of the sweeper bypass |
| a sequence-backed primary key on an edge-writable table is **refused** on the write path (`DbAllocatedKey`), not merely warned about — the one hazard whose damage is invisible when it happens | ✅ `scripts/scenarios/keys.py` |
| a refused write costs the client **one message, not its subscription**: the same connection still receives CDC for the table it was refused on, no `suspended` schema is published, the shared registry is untouched, and other tables are unaffected | ✅ `scripts/scenarios/keys.py` — asserted on the refused client's own connection |
| a client cannot suspend a table for everyone with one oversized write; the limit is discoverable as `max_row_bytes` | ✅ `scripts/scenarios/rowsize.py` — the DoS was measured before the guard existed |
| one principal's flood is served at the configured rate, every write answered exactly once and none dropped; another tenant's write during the flood is answered within milliseconds; libzb loses nothing | ✅ `scripts/scenarios/ratelimit.py` — 6 assertions; owns the only bridge |
| a row the change feed cannot carry is refused at WRITE time, both doors, atomically: edge writes get a `rejected` verdict (SQLSTATE 23514), psql an ordinary ERROR; bounded-only tables get no trigger at all | ✅ `scripts/scenarios/widthguard.py` — 6 assertions, including the small-payload fattening edit the ingress check cannot see |
| a legacy oversized row (pre-guard data) is detected by the generation producer on its first build, quarantines the table on its first CDC touch (`$KV.schemas` says `"suspended": true`), is re-flagged by every boot's preflight from the stored data, and the de-quarantine recipe (repair, reboot) readmits mechanically | ✅ `scripts/scenarios/legacybait.py` — 7 assertions; owns the only bridge |
| mutation envelope round trip, and the verdict it returns | ✅ `scripts/scenarios/mutate.py`, `examples/05-tables/web-consumer/zb-mutate.mjs` |
| the principal reaches RLS: `set_config` and the upsert share one transaction, now the pipeline's implicit one | ✅ `scripts/scenarios/writable.py`, `tiebreak.py`, `invalidate.py` — every RLS-scoped write would be refused if it did not |
| client's JetStream permission set is complete | ✅ `examples/05-tables/web-consumer/zb-probe.mjs` |
| a schema change reaches every cache: KV schema, relation decode, refusal registry, write-path catalog | ✅ `scripts/scenarios/invalidate.py` — found the added-column half unwritable until restart, and verified to *fail* before the fix |
| a malformed mutation dead-letters and does not block the queue | ✅ `scripts/scenarios/adversarial.py` |
| credentials and endpoint resolution | ✅ `scripts/scenarios/credentials.py`, `endpoint.py` |
| cross-file config coherence | ✅ `scripts/scenarios/envcheck.py` |
| the ring is refused when it cannot fit memory or a message, and out-of-range tunables clamp rather than silently becoming larger | ✅ `scripts/scenarios/sizing.py` — 7 assertions, including that the guard and the allocator report the same total |
| reconnect and fault behaviour | ✅ `scripts/scenarios/burst.py`, `downtime.py` |
| subject-token validation (dot, `*`, `>`, whitespace, length) | ✅ `src/utils.zig`, 6 tests |
| ack-subject parsing, both JetStream forms | ✅ `src/mutation_listener.zig`, 4 tests |
| header parsing survives the stripped trailing CRLF | ✅ `src/mutation_listener.zig`, 4 tests |
| a verdict never inherits the previous write's SQLSTATE | ✅ `src/mutation_listener.zig`, 3 tests |
| permanent vs transient SQLSTATE classification | ✅ `src/mutation_listener.zig`, 5 tests |
| writer role parsed from the connection URL | ✅ `src/preflight.zig`, 7 tests |
| `init.{core,write}.template.sql` renders to what it says: no eaten dollar tags, no dropped definitions, every function and event trigger present in a fresh database | ✅ `scripts/scenarios/render.py` — verified to *fail* when the bug is reinjected (2 of 8 functions, 0 of 3 triggers) |
| tombstone GC reaps past the threshold and keeps rows inside it | ✅ `scripts/scenarios/sweeper.py` — seeds ±1 minute either side of the boundary, and verified to *fail* on a too-early reap |
| the subject's principal **is** the authenticated user (`bob`, `alicex`, `admin` all refused) | ✅ `scripts/scenarios/credentials.py` §D |
| a client cannot **forge a verdict** — to itself, or to another principal — nor a dead letter on `mutation_error.>`, which is what makes PROTOCOL §7.1's outbox rules safe to follow | ✅ `scripts/scenarios/credentials.py` §D |
| the dead-letter channel `mutation_error.>` is **operator-only**: readable by the bridge's own credentials and granted to no client, because its payload carries the server's full message and a `DETAIL` can quote another tenant's rows. ⚠️ Deliberately absent from PROTOCOL.md — a client has no use for it, and naming a forbidden subject in the client's document only advertises it | ✅ `nats-server.conf.template` (not in any client's allow-list) |
| other NATS refusals (`cdc.>`, `$KV.>`, `MUTATIONS`, purge, verdict forging) | ⚠️ manual |
| **publication guard refuses a bare `ALTER PUBLICATION`** | ⚠️ manual |
| **tenant CDC routing, including DELETE carrying its tenant** | ⚠️ manual |
| **hostile tenant values quarantined end to end** | ⚠️ manual |
| **batched events reach a tenant-only grant** | ⚠️ manual |
| **RLS filters SELECT and is ignored by CDC** | ⚠️ manual |
| **publication filter on a non-key column blocks UPDATE/DELETE** | ⚠️ manual |
| **`CLUSTER` collapses per-tenant chain-build I/O 20×** | ⚠️ manual |
| **`bridge_reader` policy vs `BYPASSRLS`** | ⚠️ manual |

Run the automated set with:

```bash
zig build test                                              # the unit tests
NATS_CREDS=scripts/native/creds/alice.creds   scripts/scenarios/.venv/bin/python scripts/scenarios/writable.py
cd examples/05-tables/web-consumer && node zb-probe.mjs                        # permission set

set -a && . ./.env.admin && set +a
scripts/scenarios/.venv/bin/python scripts/scenarios/render.py   # bootstrap integrity
```

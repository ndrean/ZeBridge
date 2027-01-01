# ZeBridge wire protocol

**This is a protocol, not a framework.** ZeBridge and NATS provide primitives and a
small set of ordering guarantees; the *client* implements the sync state machine.
Reference client libraries exist (`zb-client-ts` for JavaScript hosts, `libzb` for Zig
and C-ABI hosts, §10), but they are implementations of this document, not the contract:
NATS has clients in ~40 languages, and a consumer that speaks this document needs
nothing else.

Where that boundary sits matters: if you find yourself wanting the bridge to track
per-client state, resolve conflicts, or manage local storage, that is the boundary
working, not a gap. Those belong to the client.

What this document owes you in return is precision. Several rules below are **not
guessable** — the reference web client got one of them wrong and silently dropped a
row. They are marked ⚠️.

> **Status.** Everything marked ✅ is implemented and verified against a running
> stack.

---

## 0. Two sources of truth, and one direction

**PostgreSQL is the source of truth for anything about the catalogue.
NATS is the source of truth for consumers.
The bridge projects one onto the other, and never reads its own output back.**

Everything else in this document assumes it, and it settles a whole class of design
questions at once rather than one at a time. Three that look reasonable and are not:

* **Decoding WAL tuples against the published schema.** A `RELATION` message is protocol,
not cache: it arrives inline at the LSN where the shape changed and describes the tuples
that immediately follow, which are decoded **positionally**. On replay the correct shape
is the one that was live at that LSN, not the one the catalogue holds now.
* **Building SQL from the published schema.** The write path is about to execute against
the catalogue, in a transaction. If the two disagree the catalogue wins by definition —
the statement either runs or it does not.
* **Invalidating a bridge-side cache by watching the KV.** The `schemas` bucket is
*behind* the catalogue by the ring buffer plus the flush window, and it is produced by
the bridge itself: a failed publish would become a correctness bug, and an empty bucket
could not bootstrap.

So invalidation signals travel the **WAL**, like the data: the DDL event trigger writes a
row to `zebridge_ddl_events`, that row reaches the bridge in stream order, and the bridge
bumps a catalog epoch (`src/catalog_epoch.zig`) that its caches compare against.

⚠️ **`zebridge_ddl_events` must stay in the publication**, or this entire mechanism goes
quiet without failing: the trigger still fires, the row is still written, CDC keeps
flowing for every other table, and the bridge simply never hears about a migration again.
Preflight checks it at boot and says so loudly (`src/preflight.zig`, `checkDdlPipeline`).

⚠️ **A cache that needs a bridge restart to be correct is a bug, not a limitation.** That
is process state the database can silently contradict with no path back. Tested end to end
by `scripts/scenarios/invalidate.py`, which covers all four caches a migration must reach.

---

## 1. Vocabulary — `grammar.json` is the single source

Every stream, subject and bucket name comes from `src/grammar.json`. It is a protocol
constant, not configuration: the bridge compiles it in (`src/topology.zig`), the NATS
grants are minted from its names, and both client libraries compile the same bytes in
(libzb by `@embedFile`, zb-client-ts as a packaged copy pinned byte-for-byte by its
tests). Nothing reads the file at runtime and no client is handed it. A rename is a
protocol fork, and its cost is a rebuild on every side.

The bridge serves the bytes at `GET /grammar` with `X-Grammar-Hash` (their sha256), and
the `/enroll` payload carries `grammar_hash` beside the JWT. Clients use the hash, not the
bytes: passed as `grammarHash` (zb-client-ts) or `grammarHash` in the open options
(libzb, `zb_grammar_hash()` says what the library embeds), a mismatch refuses to open
before any socket carries the wrong names. A bridge that cannot be reached is not a
mismatch: the client opens on its own copy, since NATS holds everything a provisioned
replica needs.

**A JetStream domain is deployment, not grammar.** When JetStream is reached across a
leaf link, every API subject moves from `$JS.API.` to `$JS.<domain>.API.`. The domain is
not in `grammar.json`: it is a topology choice, and a grammar bound to one would make the
client packages deployment-specific. It travels beside the credentials instead. The bridge
reads `NATS_JS_DOMAIN`; `--init-nats --js-domain <name>` writes the same name into the
server conf (`jetstream { domain }`), the grants (every `$JS.<name>.API.…` allow) and
`.env.nats`; and the `/enroll` payload carries it as `js_domain`, absent when the
deployment has none. A client passes it as `jsDomain` (zb-client-ts, and libzb's open
options) and every request it makes — streams, consumers, KV, object stores — goes under
that prefix. A wrong domain is not a mismatch the client can detect at connect: the
first request simply finds no responder (`503`, `Nats-Subject: $JS.<wrong>.API.…`), the
same symptom as a missing grant.

Enrollment and renewal also carry ordered endpoint arrays, `nats_urls` for native TCP and `nats_ws_urls` for WebSocket. A scoped identity receives its registered leaf address first, followed by the hub addresses configured by `ENROLL_NATS_URL` and `ENROLL_NATS_WS_URL`; repeated addresses are removed without changing order. Singular `nats_url` and `nats_ws_url` carry the first address for clients that read only those fields. Absent arrays fall back to the singular fields; present arrays must be nonempty lists of nonempty URL strings. Both transports' lists persist with the identity, and a new connection selects its platform's list unless an explicit `natsUrl` replaces it. Renewal saves updated lists for the next client instance; the active connection pool keeps the list it opened with. Secure and plaintext endpoints cannot share a list, and each TLS handshake verifies that endpoint's own name.

Connection failure tries the next configured endpoint with the same principal, credentials, replica, message IDs and payload bytes. Clients retain queued writes while all endpoints are unavailable and retry when service returns; a healthy hub connection is not interrupted when the leaf returns. This covers connection loss, not a live leaf whose link to the hub is broken, and does not make the hub highly available. TS disables server randomization and ignores advertised cluster updates. Native endpoint confinement relies on managed NATS configurations not advertising client endpoints; any future route cluster must set `cluster.no_advertise: true`.

The grammar carries only the static wire names — `streams`, `subjects`, `kv`,
`cdc_streams`, `open_tenant`, `generations`, `results`. Which tables replicate, and their
tenancy and LWW columns, is not in this file: that lives in `zebridge_catalogue` (§8b).

```json
{
  "streams": {
    "cdc": "CDC",
    "mutations": "MUTATIONS",
    "verdicts": "VERDICTS"
  },
  "open_tenant": "_default",
  "cdc_streams": {
    "tenant_prefix": "CDC_",
    "public": "CDC_PUBLIC"
  },
  "subjects": {
    "cdc_prefix": "cdc",
    "mutations_prefix": "mutation",
    "mutation_pattern": "mutation.{[principal]s}.{[table]s}.{[operation]s}",
    "mutation_error_prefix": "mutation_error",
    "mutation_error_pattern": "mutation_error.{[table]s}",
    "mutation_ack_prefix": "mutation_ack",
    "mutation_ack_pattern": "mutation_ack.{[principal]s}.{[msg_id]s}",
    "query_prefix": "query",
    "query_pattern": "query.{[tenant]s}.{[name]s}"
  },
  "kv": {
    "schemas": "schemas",
    "tenants": "tenants",
    "live": "live"
  },
  "generations": {
    "kv": "generations",
    "bucket_prefix": "gen-"
  },
  "results": {
    "bucket_prefix": "res-",
    "inline_max_bytes": 262144,
    "max_age_seconds": 600
  }
}
```

**Renaming anything here requires restarting the bridge *and* re-provisioning the
NATS server.** The names are read once at startup; a change applied to only one
side produces a bridge publishing into a subject space nobody reads, with no error on
either side.

Every key here is read by something.

| key | read by |
| --- | --- |
| `streams.*` | the bridge creates `MUTATIONS` and `VERDICTS` at boot when missing, and never edits them; the bridge names `MUTATIONS` for its ingress consumer, and clients name `VERDICTS` to collect stored verdicts and the ban (§7.4b). `streams.cdc` is the pre-tenant name of the single CDC stream: the bridge echoes it at boot, and a client falls back to it only when `cdc_streams` is absent |
| `open_tenant` | bridge (routing for tenant-agnostic tables), clients (the shared subject/KV token) |
| `cdc_streams.*` | bridge — at boot it creates any missing `CDC_<TENANT>` stream and sets `CDC_PUBLIC`'s subjects from the catalogue |
| `subjects.cdc_prefix` | bridge (CDC subject), clients (subscription) |
| `subjects.mutations_prefix` | bridge (consumer filter, and the MUTATIONS subjects when it creates the stream) |
| `kv.schemas` | bridge (`$KV.schemas.<table>`), clients |
| `kv.tenants` | bridge (`$KV.tenants.<principal>`), clients |
| `kv.live` | clients write their heartbeat (`$KV.live.<tenant>.<principal>`), the bridge reads the bucket (§11) |
| `generations.*` | bridge (generation producer), clients (the `gen-<tenant>` buckets) |
| `results.*` | responders and the asking library: an answer larger than `inline_max_bytes` goes to the asking tenant's `res-<tenant>` object store, kept `max_age_seconds` (§2) |

---

## 2. Channels

**Seven**, one row each in the table below, with different durability characteristics,
chosen deliberately rather than incidentally. The bridge writes five; the clients write two:
`MUTATIONS`, and their heartbeats in `live` (§11).

```mermaid
flowchart TD
  B[ZeBridge]-->|"$KV.schemas.&lt;table&gt;"| KV[["KV: schemas<br/>last value per key"]]
  B -->|"$KV.tenants.&lt;principal&gt;"| TEN[["KV: tenants<br/>principal → tenant"]]
  B -->|"cdc.[&lt;tenant&gt;.]&lt;table&gt;.&lt;op&gt;"| CDC[["Streams: CDC_PUBLIC, CDC_&lt;tenant&gt;<br/>time-bounded"]]
  B -->|"manifest + chain objects"| GEN[["KV: generations<br/>+ OBJ gen-&lt;tenant&gt;"]]
  KV --> C[Client]
  TEN --> C
  CDC --> C
  GEN --> C
  C -->|"mutation.&lt;principal&gt;.&lt;table&gt;.&lt;op&gt;"| MUT[["Stream: MUTATIONS<br/>writes"]]
  MUT --> B
  B -->|"mutation_ack.&lt;principal&gt;.&lt;msg_id&gt;"| VER[["Stream: VERDICTS"]]
  VER --> C
  C -->|"$KV.live.&lt;tenant&gt;.&lt;principal&gt;"| LIVE[["KV: live<br/>heartbeats, TTL"]]
  LIVE --> B
  C --> L[(Local store<br/>SQLite / PG / …)]
```

| channel | kind | direction | why |
| --- | --- | --- | --- |
| `schemas` | **KV bucket** | bridge → client | Last-value-per-key. A client connecting at any time gets the current schema without replay. Schema is *state*, not an event. |
| `tenants` | **KV bucket** | bridge → client | `$KV.tenants.<principal>` → the principal's memberships, a JSON array, kept current from `zebridge_user_tenants` (§6, Step 0). One key per principal, granted per principal. |
| `CDC_PUBLIC`, `CDC_<tenant>` | **streams** | bridge → client | Ordered, replayable, time-bounded. Changes are *events*: public tables on `CDC_PUBLIC`, a tenant's tables on its own stream (§4). |
| `generations` + `gen-<tenant>` | **KV + object store** | bridge → client | The seed source (§6): one chain manifest per `<tenant>.<table>`, objects chunked by the store itself — a seed is *state*, built on a cadence, never served per request. |
| `MUTATIONS` | **stream** | admission → bridge | Private `$ZB.mutation.<principal>` capture in production, aggregate principal count/byte limits, discard new, no age expiry. Legacy mode captures public routes and only caps each route. |
| `MUTATIONS_ERRORS` | **stream** | bridge → operator | Admission mode dead letters on `mutation_error.<table>`, separate 64 MiB/2 h discard-old diagnostics. |
| `live` | **KV bucket** | client → bridge | Each client's heartbeat, `$KV.live.<tenant>.<principal>`, expiring after `FLEET_TTL_SECONDS`; the bridge reads it for the fleet metrics (§11). |
| `VERDICTS` | **stream** | bridge → client | The verdicts answering writes (`mutation_ack.<principal>.<msg_id>`) the ban (`mutation_ack.<principal>.revoked`) and the membership notice (`mutation_ack.<principal>.tenants`), kept 2 h for a client that was offline. One message per subject, discard old: verdicts never take the space writes need, and a verdict pushed out early costs one idempotent replay. |

### `query.<tenant>.<name>` is request/reply, not a stream

An answer too large for one message (`results.inline_max_bytes`, 256 KB) is written to
the asking tenant's object store `res-<tenant>` and the reply is
`{"zb_object": {"bucket", "name", "bytes"}}` naming it; the asking library fetches it and
hands the host the answer, so a host never sees which way an answer travelled. The bucket
is created on first use with `results.max_age_seconds` (600), so answers expire on their
own and nobody sweeps them.

A client may publish to `query.<tenant>.<name>` for its own tenant and the open one; a
service holding a **responder** credential (SECURITY §1.6) — tagged with the tenants it
serves, granted the query subjects of those tenants and the open one — answers on the client's inbox. Root responder credentials allow inbox replies; a restricted leaf link permits only
`_INBOX.<principal>.query.<authorized-tenant>.<nonce>` replies. Nothing is stored: no stream, no consumer, no
position. The bridge is not involved beyond rendering the grant and serving the name in
the grammar. What a service answers is its own contract — the reference service
(`examples/08-map/poi_service.py`) takes named queries with parameters, never SQL, and
answers rows in the chain object's shape (`columns`, `rows`), which a client keeps in an
on-demand table with the same version-guarded upsert a chain uses.

### Writes and verdicts are two streams

```
mutation.>          the writes        client → bridge    stream MUTATIONS
mutation_ack.>      verdicts (§7.4b)  bridge → client    stream VERDICTS
```

⚠️ **Verdicts are stored, so they are durable.** A verdict is an ordinary retained
message in `VERDICTS` (one per subject, discard old), which is what lets a client that was
offline collect the answers it missed —
something a core-NATS reply, a `-NAK` or a JetStream advisory could not do. The
collection itself is one per-key direct get per pending outbox entry (§7.4b), granted
per principal; both reference clients do it before replaying anything.

⚠️ **They are separate subject spaces on purpose.** The bridge's ingress consumer filters
on `mutation.>`, so publishing a verdict under that prefix would feed it back in as if it
were a write — a loop ending in a poison pill.

### One number that changes what "idempotent" means

Every stream here runs a **duplicate window of 2 minutes**.
`Nats-Msg-Id` deduplication only holds *inside* that window.

⚠️ So "a retry is idempotent rather than a second write" (§7.1) is true for a prompt retry
and **false for a resumed outbox**: a client returning after ten minutes and re-sending a
queued write gets a genuinely new stream message, with `duplicate: false` in its PubAck.
The row is still protected — last-write-wins compares the same version and refuses the
repeat (§7.3) — but the *transport* no longer collapses it, so a client must not treat the
absence of `duplicate: true` as proof the write is new.

⚠️ **KV and CDC are independent subscriptions.** The bridge publishes schema before
the row that depends on it, but a client receives them over two separate flows and
can observe them in either order. §5 is how you handle that.

---

## 3. Schemas — KV bucket `schemas` ✅

**Subject:** `$KV.schemas.<table>` — key is the bare table name.

JetStream exposes a bucket as the subject space `$KV.<bucket>.<key>`, so the bridge
writes a bucket by publishing there. Clients should use their NATS client's KV API
(`kv.get`, `kv.watch`) rather than subscribing to the raw subject.

### Payload

```json
{
  "table":  "users",
  "pg":     { "columns": [ { "name": "id", "type": "bigint" }, … ] },
  "sqlite": { "columns": [ { "name": "id", "type": "INTEGER" }, … ] },
  "pk": "id",
  "pk_columns": ["id"],
  "lsn": 25429824
}
```

Root keys are `table`, `pg`, `sqlite`, `lsn`, `pk`, `pk_columns`, `indexes`, `foreign_keys`, `max_row_bytes`, plus the **write contract**: `version_column`, `tombstone_column`, `tiebreak_column`, `tenant_column`, `writable`, `ordering`, `incarnation`, `mutation_timeout_ms` and `replica_identity`. `indexes` and `foreign_keys` are dialect-neutral (a `CREATE INDEX` and a `FOREIGN KEY` clause read the same on every engine), so they sit at the root; `pg` and `sqlite` carry only column types, and a client reads the block its engine speaks — SQLite replicas the `sqlite` block, PostgreSQL replicas (PGlite, a local server) the `pg` block (§10).

`pk_columns` is the whole primary key in key order; `pk` is the legacy single-column
form and is `null` for a composite key. Both live at the root and only there: the key
is a fact about the table (`pg_index`), not about a dialect, so it sits with the other
dialect-independent facts rather than inside `sqlite` or `pg`.

`renamed` appears only on the schema event produced by an
`ALTER TABLE … RENAME COLUMN`, mapping each new column name to its old one
(`{"email_address": "email"}`). It is derived server-side from
`pg_attribute.attnum`, which a rename never changes. A client applies it as a local
`RENAME COLUMN` before diffing the column lists, so existing values survive; a client
that ignores it falls back to reading the rename as drop-plus-add, which keeps the
table but resets that column's values.

`version_column` is the column to send back as `version` (§7.3); `tombstone_column` is
`null` when the table deletes physically rather than softly (§7.5). `tenant_column` is the
catalogue's `tenant_col` (`zebridge_catalogue`, §8b), or `null` for a table every principal
reads and writes the same content of — every internal `zebridge_*` table, and any table
whose catalogue row is public (`tenant_col IS NULL`, the reason recorded in
`public_reason`). Drives which token a client uses when it builds a chain-manifest
KV key or object-store name for that specific table: its own resolved tenant when `tenant_column` is set, the
shared open-tenant token when it is `null`, so every principal converges on the one shared
entry of a tenant-agnostic table (§6, "Connection Flow").

`ordering: 1` advertises support for [ordered ingress (version 1)](#ordered-ingress-version-1). A client refuses an explicit `after(writeId)` dependency when the descriptor omits this capability.

`incarnation` is the table's current incarnation, a positive integer: a table dropped and re-created under its name, or restored from a backup, is a new incarnation. When the key is present, the bridge checks every stamped write against it and a client stamps every new edit (§7.8). `"incarnation": null` means the bridge asks for stamps but cannot state this table's identity, or cannot read its own stamping policy: it withholds writes, and the same descriptor says `"writable": false`. When the key is absent, the bridge does not ask for stamps and a client sends its writes unstamped.

`tiebreak_column` is the configured server-stamped writer column when it exists, otherwise `null`. Clients may omit an own-echo baseline copy only for a single pending outbox write whose normalized version and `client_id` both match the CDC row through this column. Equal timestamps alone do not prove an echo. An absent field, missing identity, peer identity, or owed undo retains conservative capture.

⚠️ **This payload is always JSON, unconditionally — never MessagePack.** Unlike the CDC and
chain payloads (§4, §6), there is no `--json` flag or runtime choice for schema:
the bridge hardcodes JSON here regardless of how it encodes everything else. Small, rare
payloads (one per table, at boot and on DDL) where human-readability (`nats kv get schemas
<table>`) outweighs MessagePack's compactness, and worth stating explicitly rather than
leaving a reader to infer it from the ` ```json ` fence below.

Each entry in `pg.columns[]` (and `sqlite.columns[]`) may carry `default`: the column's CONSTANT default as a DDL-ready literal (`5`, `true`, `'plain'`), absent when there is no default or it is an expression (`now()`, `nextval(...)`). A client adds the column WITH it, so its engine fills the existing rows and an `ADD COLUMN ... DEFAULT x` converges without a re-seed; a volatile default cannot, and needs `zebridge_reseed`. Each entry also carries `required` — `true` when the column is `NOT NULL`
with no default, so a mutation omitting it is refused (§7.2).

Each descriptor carries `seed_epoch` (integer, from `zebridge_catalogue.seed_epoch`). A client stores the epoch it seeded at beside its watermark; a descriptor whose epoch is above it means `zebridge_reseed(table)` ran upstream (by hand, or by the DDL trigger on a key-shape or column-type change): the client drops the watermark and seeds from a fresh full — refusing any manifest whose `seed_epoch` is still below the descriptor's. `SELECT zebridge_reseed('t')` bumps `t` and every table reaching it by foreign key.

A client also keeps the KEY SHAPE it built each table with (the `pk_columns` in order, each with its dialect type) and the type of every column. A descriptor with a different key shape is a re-key: the local table is rebuilt empty and re-seeded. A changed type on a non-key column is altered in place where the engine can, rebuilt keeping the rows where it cannot. Column names alone never decide either. The full table of shapes is `MIGRATIONS.md`.

⚠️ **`max_row_bytes` is the widest row this deployment can carry** — check a write against
it before sending. A mutation above it is refused with `RowTooLargeToReplicate`, because
storing it would produce a row CDC cannot pack, which suspends the table for every client
(§9).

It is published rather than documented as a constant because it is a **deployment**
setting: it differs between installations and an operator may raise it, so a client that
hardcoded the number would be wrong the day that happened — and a consumer author has no
way to read the bridge's environment. Treat it as an upper bound to stay under, not a
budget to fill: the encoded CDC event carries every column plus its name, so it is always
larger than the payload you send.

⚠️ **A non-null `version_column` does not mean a table accepts edge writes.**
Writability is a *grant*, granted separately with `zebridge_grant_edge_writes` (§7.4) —
`users` publishes `version_column: "updated_at"` yet refuses every write with SQLSTATE
`42501`, because the writer role has no `INSERT` on it: the column exists and would
serve, but the privilege was never given. Check `writable`, not `version_column`, before
offering to edit a table.

`writable` is `true` when the table has a usable version column, the writer role holds
`INSERT`, and its primary key is not database-allocated (a serial/identity key refuses
edge writes outright, `DbAllocatedKey`, independent of the grant) — the same combined
verdict preflight computes and logs at boot. `false` means at least one of those fails,
permanently until the DBA changes it. `null` means "not yet checked" — a table that
raced this publish before its own edge-writability report landed; a follow-up publish
usually comes shortly after.

**A client refuses a new edit when `writable` is `false`**, before it changes the local row or queues anything. `null` refuses nothing: the bridge still judges the write. A later `false` does not affect a write already queued: it is still sent, and the bridge settles it (§7.8).

This is a **whole-bridge** fact today, not a per-principal one: there is one
`bridge_writer` role, so `writable` is the same answer for every client. If per-principal
write grants exist in a future deployment, expect this field's *computation* to sharpen
accordingly — its meaning ("can I write this table") does not change, so no client-side
migration is implied by that evolution.

A **suspended** table (§9, `"suspended": true`) always carries `"writable": false`,
regardless of what preflight concluded about its grant — a suspended table has no CDC
path, so an optimistic write could never be confirmed or corrected even if PostgreSQL
would otherwise accept it. Check `suspended` before `writable`.

* `table` duplicates the KV key. The **key remains authoritative** — if they ever
  disagree, trust the key. The field exists so the value is self-describing like every
  other payload in the protocol (CDC events and this schema's own
  tombstone both carry `table`), which matters once a payload travels without its key:
  logs, caches, forwarding.
* `pg.columns[].type` is **`format_type(atttypid, atttypmod)`** — the type as PostgreSQL
  spells it, *with* modifiers: `bigint`, `character varying(255)`, `numeric(20,8)`,
  `timestamp with time zone`, `integer[]` — and with the declared array dimensions,
  which `format_type` drops: a column declared `int[][]` is `integer[][]` here
  (`attndims`). A PostgreSQL replica reads that as it reads `integer[]`; a DuckDB
  replica needs the depth, its lists being typed by it.

  ⚠️ **Not `information_schema.data_type`**, which reports `numeric` for `numeric(20,8)`
  and a bare **`ARRAY`** for every array type, losing the element type.
* Both blocks name the columns the publication carries — a table with a column
  list (`ALTER PUBLICATION … ADD TABLE t (a, b)`; `zebridge_enable` builds one that
  leaves out tsvector, tsquery, xml and range columns, and whatever the caller's
  `columns` left out) is that list to every replica, on the descriptor, the chain and
  CDC alike. The list is the one in the bridge's own publication (`--pub`); another
  publication naming the table does not narrow it. Two rules of PostgreSQL's apply:
  a column list must cover the replica identity — the key and, for a tenant-scoped
  table, the tenant column — or PostgreSQL refuses every UPDATE on the table; and
  one slot cannot follow two publications that name the same table with different
  column lists (`cannot use different column lists for table … in different
  publications`), so a second list for a table is another bridge's.
* `sqlite.columns[].type` is the SQLite dialect derived by the bridge — one of
  `INTEGER`, `REAL`, `TEXT`, `BLOB`, so a client creates the table `STRICT`: a value
  that is not of the column's type is refused at the bind, never stored as whatever
  arrived (both clients do).
* `lsn` is the WAL position this schema is valid from. For DDL-driven schemas it is
  the exact position of the DDL event; for boot-time schemas it is the WAL position
  read once at bridge startup.

### Type mapping

⚠️ **`numeric` / `decimal` map to `TEXT`, not `REAL`.** PostgreSQL `NUMERIC` is
arbitrary precision; SQLite `REAL` is float64, so money silently loses digits. The
CDC path also delivers numerics as **strings**, so `REAL` would contradict the data.
`float4`/`float8`/`real`/`double precision` do map to `REAL` — those are genuine
IEEE-754. **`bytea` maps to `BLOB`**, and so do PostGIS `geometry` and `geography`:
the bytes PostgreSQL sends (EWKB for the PostGIS types) are carried untouched and
stored as bytes; a map client decodes EWKB itself. **pgvector's `vector`, `halfvec`
and `sparsevec` map to `BLOB` too, and so does `bit(n)`**, in a shape a client reads
with no conversion (see §4). `bit varying` stays `TEXT`, as `'0101'`. Type modifiers
are ignored for the mapping (`geometry(Point,4326)` is `geometry`, `vector(1536)` is
`vector`). Everything unrecognised falls back to `TEXT`.

PostGIS and pgvector are the two supported extensions: their type OIDs are read
from `pg_type` at boot, since an extension type's OID differs per database, and read
again when a new table's schema names an OID the bridge does not know, before refusing
it: a table created with such a column after the extension, on a running bridge, needs no
restart. A column of such a type added to a table already published is first met by the
decoder, which cannot look types up; the table is suspended until a restart. A column
of any other extension type, or of a built-in type the decoder does not implement,
refuses the table at boot rather than shipping bytes it cannot name. `tsvector`,
`tsquery`, `xml` and the range types are left out of the publication by
`zebridge_enable` (a column list, §3 above): they never travel.

### Three states, and a client must distinguish all three

A value in the `schemas` bucket is one of three things. They are distinguished by
root-level flags, and a client that collapses them will either lose data or hang:

| value | meaning | client action |
| --- | --- | --- |
| has `sqlite.columns` | live schema | create or migrate the local table |
| `"dropped": true` | table is **gone** upstream | drop the local table |
| `"suspended": true` | table **exists but is not replicating** | freeze: keep local rows, stop expecting events |

⚠️ **`suspended` is not `dropped`.** Treating a suspension as a tombstone destroys the
client's rows over what is usually a migration mistake that will be fixed in minutes —
and the client cannot re-seed afterwards, since the producer skips a suspended
table — no fresh chain either. Treating it as a live schema is the opposite failure: the table looks healthy
and silently never updates again.

### Tombstones

```json
{ "table": "orders", "dropped": true, "lsn": 25360144 }
```

⚠️ A dropped table publishes a **tombstone value**, it does not delete the KV key. A
deleted key is indistinguishable from "never seen", so a client that connects after
the DROP would never learn the table is gone. On receiving this, drop the local
table. (A client should *also* handle a genuine KV `DEL`/`PURGE` as a drop, since an
operator may purge a key manually.)

### Suspensions

```json
{ "table": "t_nopk", "suspended": true, "reason": "no_primary_key", "lsn": 25722184 }
```

Published when the bridge refuses a table. The reasons:

| `reason` | meaning | fix |
| --- | --- | --- |
| `no_primary_key` | rows cannot be identified, so DELETE is ambiguous (§9) | add a primary key |
| `no_cdc_subject` | the table is published, but the catalogue makes it neither tenant-scoped nor public | `zebridge_enable(...)` |
| `unsupported_column_type` | a column's type cannot be decoded and is not an enum (§4) | change or drop that column |
| `row_too_large` | a row exceeded the bridge's per-event buffer (`BASE_BUF`) | shrink the row: it lifts at the first write that fits after a 30 s cooldown; or restart with a larger buffer — a restart with the same buffer re-measures the widest row and keeps the suspension |
| `too_many_columns` | a migration grew the table past the columns one event can carry (`MAX_COLUMNS`, sized at boot from the widest table, doubled) | restart the bridge (it re-detects), or set `MAX_COLUMNS`; dropping columns lifts it live. Rows written while suspended were dropped: a lift after drops, live or across the restart, bumps the table's `seed_epoch` so every replica re-seeds |
| `schema_too_large` | the table's schema descriptor is wider than the bridge's per-event buffer (`BASE_BUF`), so it cannot be published | restart with a larger buffer (the bridge names the one that fits), or a DDL whose descriptor fits lifts it live |
| `no_tenant_column` | the catalogue names a tenant column this table does not have | add the column, or correct the catalogue row |
| `tenant_not_in_replica_identity` | the tenant column is outside the replica identity, so a DELETE could not be routed to a tenant at all | add a unique index covering `(tenant, pk)` and point `REPLICA IDENTITY` at it |

⚠️ **Treat an unrecognised `reason` as "suspended, cause unknown" rather than a parse error** — the set grows, and a client that throws on a new value stops replicating a table it could have simply left alone.

Like a tombstone it carries **no columns**, because a client must not build a table
from it. Unlike a tombstone the table still exists in PostgreSQL, and the suspension
lifts by itself the moment the shape is fixed.

While a table is suspended:

* its CDC events are **dropped at the bridge** — nothing reaches the `CDC` stream;
* the generation producer skips it, so its chain stops refreshing (§6);
* the previous live schema is **overwritten** by this value, so a client connecting
  later cannot read a stale shape and build a table that will never receive rows.

`lsn` is the position replication stopped at. A client already holding rows is
internally consistent as of that LSN — its data and its schema agree, and nothing
further will contradict them. That is why freezing is correct and dropping is not.

**Recovery** needs no special signal: when a primary key is added, the DDL event
produces an ordinary live schema on the same key. `row_too_large` lifts live, at the first
write that fits after a cooldown; `too_many_columns` and `schema_too_large` lift on a
bridge **restart** (or a migration that fits). The client sees the same thing either way: a schema with columns arrives again. A client should treat "a schema with
columns arrived for a suspended table" as resume, migrate normally, and re-seed if it
needs to.

---

## 4. CDC — streams `CDC_PUBLIC` and `CDC_<tenant>` ✅

**Subjects:** `cdc.<table>.<operation>` on `CDC_PUBLIC` for a public table,
`cdc.<tenant>.<table>.<operation>` on `CDC_<tenant>` for a tenant-scoped one, where
operation is `insert` / `update` / `delete`, lowercase. The examples below use the
public form; a tenant-scoped table carries its tenant token between `cdc` and the table.

Two suffixes exist:

* `cdc.<table>.<op>.batch` — the message body is an **array** of events.
* `cdc.<table>.update.transition` / `.data` — only when `TRANSITION_RULES` is
  configured for that table, and only for UPDATE.

⚠️ **A message body is either a single event object or an array of them**, on
subjects that differ only by the `.batch` suffix. Decode defensively:

```js
const events = Array.isArray(decoded) ? decoded : [decoded];
```

⚠️ **Every event in a batch shares that batch's subject** — the bridge groups by
subject before publishing, so a `cdc.users.insert.batch` message contains only
`users` INSERTs. The payload's `subject` field always equals the message subject;
that is the contract.

### Ordering — what is guaranteed, and the foreign-key rule

**Per lane** — one table's events (`cdc.[tenant.]<table>.*`) — order on the stream is
arrival order in PostgreSQL, always, including across verb changes on the same key.

**Across tables there is no ordering guarantee**, even for rows written in one
PostgreSQL transaction: the bridge groups a flush run per lane, emitted in
first-appearance order, so a child row can reach the stream before the parent it
references. Concretely, with `order_items.order_id → orders.id` and one flush run
(≤500 ms of WAL) holding:

```
1. INSERT order_items (id=1000, order_id=41)   -- txn A: item for an existing order
2. INSERT orders      (id=42)                  -- txn B begins
3. INSERT order_items (id=1001, order_id=42)   -- txn B: child of that new order
```

lane `order_items` appears first (event 1), so its group collects **both** item
events and publishes ahead of lane `orders` — on the stream, item 1001 arrives
before order 42, even though PostgreSQL committed them in one transaction, parent
first. A replica that declares no foreign keys never notices — applies are per-row
primary-key upserts and the final state converges; the child is merely "orphaned" for
the milliseconds between the two applies.

A replica that **does** declare foreign keys must handle this itself, and both
engines make it a consumer-side rule with no wire change:

* declare the constraints `DEFERRABLE INITIALLY DEFERRED` (PostgreSQL and SQLite
  both accept this in DDL), or in SQLite enable `PRAGMA defer_foreign_keys = ON` at the start of **each** apply transaction (it resets at every COMMIT — and never set
  it to `0` mid-transaction, which discards the tracked violations);
* apply CDC in transactions batched so a parent and its child land before the same COMMIT. Every event carries `lsn`, and commit order **is** `lsn` order, so the robust form is a small `lsn`-sorted reorder window — the interleave distance is bounded by one flush run (at most a few thousand events, occasionally spanning two adjacent runs), never unbounded;
* a deferred violation surfacing at COMMIT means the batch was cut between a child and its parent: widen the batch (pull more messages) and retry, rather than treating it as data corruption.

The simplest correct choice remains not declaring foreign keys on the replica at all — the source database already enforces them, and a replica's job is to converge
on what the source accepted. The reference clients do declare them (the descriptor carries `foreign_keys`, §3): each apply transaction defers the check to COMMIT, and a child whose parent has not arrived is parked durably in `_zebridge_inbox` and retried after later batches (§7.1). libzb's DuckDB engine is the exception: a DuckDB replica carries no foreign-key constraints at all, because DuckDB can neither defer a check to COMMIT nor relax it for a seed, and a seed's chains are cut per table at different times; its rows converge to PostgreSQL's, where the constraint holds.

### Event payload

```json
{
  "table": "users",
  "operation": "INSERT",
  "subject": "cdc.users.insert",
  "msg_id": "1841bb8-users-insert",
  "relation_id": 16415,
  "lsn": 25257616,
  "data": { "id": 8, "name": "alice", "email": "a@x.com" }
}
```

`operation` is uppercase in the payload and lowercase in the subject.

`msg_id` is `<lsn-hex>-<table>-<operation>` and is set as `Nats-Msg-Id`, so
JetStream deduplicates retries. Batches use `batch-<first msg_id>-to-<last msg_id>`.

### What `data` contains, by operation

| operation | `data` |
| --- | --- |
| INSERT | all columns, new values |
| UPDATE | all columns the UPDATE could observe — see the omission rule below — plus `old.<column>` entries **only if** the table is `REPLICA IDENTITY FULL` |
| DELETE | ⚠️ under `REPLICA IDENTITY DEFAULT`: **the primary key populated, every other column `null`** |

⚠️ **A table with a tombstone column emits no `cdc.<table>.delete` at all.** If its
catalogue row names a tombstone (`tombstone_col`, §7.5), the bridge **drops every physical DELETE** for that table — not only the sweeper's reaps. Deletes reach clients as an `update` setting the tombstone, and the physical removal that follows once the tombstone ages out is deliberately not forwarded: the client already removed the row when the soft delete arrived, and re-sending it would cost one message per reaped row per client for a row they know is gone.

So a `cdc.test_types.delete` handler on such a table is a handler that never fires. Verified by `scripts/scenarios/reaps.py`, which also asserts the converse — a table **without** a tombstone still emits real deletes, since suppressing those would strand rows in every replica with no later event able to remove them.

⚠️ A DELETE with nulls everywhere but the PK is **not** data loss — it is what `REPLICA IDENTITY DEFAULT` sends, and it is sufficient to delete by key. Do not treat it as a malformed event.

⚠️ `old.*` keys are present on every UPDATE for a FULL table. On a DEFAULT table they are **usually** absent — but they **do** appear when the UPDATE changes the primary key, because the old key is the only way to locate the row. A client must not assume they exist, and must not assume they don't.

⚠️ **A changed primary key arrives as one UPDATE, not as a DELETE plus an INSERT.** A
client that upserts on the new key alone inserts a second row and keeps the old one forever — measured: `UPDATE test_types SET id = 888001 WHERE id = 777006` left PostgreSQL with one row and an unpatched replica with two. Delete `old.<pk>` before applying the row, and see §7.2 on why an editable primary key is a poor choice in the first place.

#### An absent key on an UPDATE means "unchanged", never "null"

PostgreSQL does not resend a **TOASTed** value (roughly: any value that did not fit
inline, so large `text`, `jsonb`, `bytea`, arrays) when an UPDATE did not modify it. On
the wire that column carries pgoutput's `'u'` marker and no bytes.

ZeBridge encodes this by **omitting the column from `data`**. So on an UPDATE:

| in `data` | meaning |
| --- | --- |
| key present, value `null` | the column **is** SQL NULL |
| key present, any other value | the column has that value |
| **key absent** | the column was not modified — **keep whatever you have** |

**A client must apply only the keys present.** Building an UPDATE from
`Object.keys(data)` does the right thing automatically; expanding to the full column
list and defaulting the missing ones to null erases data PostgreSQL never touched. The
reference clients do the former: an `UPDATE` of the present keys when the row exists
locally, the upsert (`INSERT … ON CONFLICT DO UPDATE SET` over the present keys) when it
does not (§10).

Only UPDATE can omit a column: INSERT and chain rows always carry every column, and
a DELETE carries the key (plus nulls under DEFAULT identity, as above).

### Value encoding

⚠️ **Always MessagePack, unconditionally — never JSON.** No flag or setting changes this.
Every CDC event and every chain payload (§6) is MessagePack, full stop — the mirror image
of schema's "always JSON" (§3). A client carries no JSON fallback for this payload: the
bridge cannot produce one, and a fallback here is dead code that only obscures a genuine
decode failure.

* `numeric` arrives as a **string** (`"123.45000000"`) to preserve precision.
* a column PostgreSQL sent in **text format** (it does this per column, even under
  `binary 'true'`, for any type with no binary send function) arrives as that text
  verbatim — no type-specific decoding is applied or needed.
* `jsonb` arrives as its JSON text — a string, which a PostgreSQL replica parses back
  into a document and a SQLite replica stores as text.
* **arrays arrive as JSON text**: `["a","b"]`, nested arrays nested, `NULL` elements
  as `null`, integer and float elements as numbers, booleans as `true`/`false`,
  everything else (text, uuid, timestamps, numeric — which keeps its digits — jsonb,
  bytea as `\x` hex) as JSON strings. A SQLite replica stores the text and reads it
  with `json_each`, `json_extract`, `json_array_length`; a PostgreSQL-engine replica
  converts it to the array literal on apply (`pgArrayLiteral` of the parsed list).
  A client WRITING an array column sends a real array in the payload; the bridge renders
  the literal for PostgreSQL.
* **`bytea` arrives as MessagePack `bin`** — bytes, never a string — and so do the
  PostGIS `geometry`/`geography` types, as EWKB. A client binds them as a BLOB. A
  client WRITING such a column sends `bin` too (the TypeScript client: a
  `Uint8Array`; the C ABI: the `{"$bin": "<base64>"}` marker); the bridge renders it
  as the hex text PostgreSQL's input functions read (`\x…` for bytea, bare EWKB hex
  for geometry). The row-width guard measures a bytea as its length plus a five-byte
  header, and a geometry, a vector or a `bit(n)` by `pg_column_size` — the stored
  size, an approximation from above of the wire's.
* **pgvector arrives as MessagePack `bin`, normalised.** pgvector's own binary form
  carries a dimension header and big-endian floats, which nothing on a device reads
  as is; the bridge strips the header and turns the numbers little-endian, so the
  BLOB is exactly what sqlite-vec's `vec_f32`, a `Float32Array` or
  `struct.unpack('<3f')` read. `vector` is `dim × float32`; `halfvec` is `dim ×
  float16`; the dimension is the length over the element size. `sparsevec` keeps a
  header, since its dimension is not its length: `u32 dim, u32 nnz, nnz × u32 index
  (0-based), nnz × float32`, all little-endian. `bit(n)` is its packed bits, MSB
  first, zero-padded to a byte and without PostgreSQL's length word — what
  `binary_quantize` produces and what sqlite-vec's `vec_bit` reads; `bit varying`
  travels as `'0101'` text, since its length is part of the value. A client WRITING
  such a column sends the same BLOB; the bridge renders pgvector's text form
  (`[1,2,3]`, `{1:0.5,3:2}/5` with 1-based indices, `'101'` trimmed to a `bit(n)`'s
  declared length). A PostgreSQL-engine replica binds that text form on apply too
  (`vecLiteral` in both clients); a SQLite replica stores the BLOB as it is.
* **`timestamptz` arrives as ISO-8601 with `Z`; `timestamp` arrives without it.** The
  suffix is not decoration — `timestamptz` is stored as UTC, so `Z` states a recorded
  fact, while `timestamp` is a naive wall-clock reading with no zone. A client must
  **not** localise a value that has no suffix: `new Date("2025-10-26T10:00:00.000000")`
  parses as *local* time in JavaScript, which shifts it. Treat it as the literal clock
  reading the database holds.

  ⚠️ Note most ORMs produce naive columns by default — Ecto's `timestamps()` and Rails'
  `t.timestamps` both create `timestamp without time zone`. The `zebridge_timestamp_guard_t`
  event trigger refuses a new naive column in `public`, so this applies to tables that
  predate it, or where it is disabled.

---

## 5. The client state machine ⚠️ ✅

The core of the protocol, and the part most easily got wrong.

```mermaid
sequenceDiagram
    participant PG@{ "type" : "database" }
    participant B as ZeBridge
    participant KV as KV schemas
    participant S as CDC stream
    participant C as Client


    PG->>B: WAL: DDL event, then row
    Note over PG,B: ALTER TABLE users... 
    B->>KV: schema (lsn=X)
    NOTE over PG,B:INSERT INTO users...
    B->>S: cdc.users.insert (lsn>X)

    par independent subscriptions
        KV--)C: schema
    and
        S--)C: row
    end

    Note over C: the row may arrive FIRST

    alt row arrives before schema
        C->>C: unknown column → HOLD
        KV--)C: schema (lsn=X)
        C->>C: ALTER TABLE locally
        C->>C: DRAIN held events
    else schema arrives first
        C->>C: ALTER TABLE locally
        C->>C: apply row normally
    end
```

### The rule

```mermaid
stateDiagram-v2
    [*] --> Syncing: connect
    Syncing --> Ready: kv.watch() replays<br/>current schemas
    Ready --> Ready: row, all columns known → apply
    Ready --> Holding: row has unknown column
    Holding --> Ready: newer schema arrives<br/>→ migrate → drain
    Ready --> Rebuilding: change SQLite cannot do in place
    Rebuilding --> Ready: recreate + copy common columns<br/>(data preserved)
    Ready --> [*]: tombstone → drop table
```

### ⚠️ Run the gap check only after every initial schema is applied

The KV watch replays existing schemas on connect and marks the last one with `delta === 0`.
That marker means *"this is the final entry"*, *not* *"this entry has been applied"* — the
migration for it is still ahead, and it is asynchronous.

A client that treats the marker as "initialisation complete" starts its gap check while the
last table is still being created, reads a table list that does not contain it, and **never
seeds it**. Observed in a live run: two tables, `users` seeded, `test_types` silently
skipped, and the client still reporting every table seeded. It
had rows only because the CDC stream happened to still hold every insert from `first_seq`;
after any rotation that table would have been quietly empty.

Apply the entry first, *then* signal that initialisation is done.

### Two positions, and they are not interchangeable

A client persists **two** numbers, not one. They live in different coordinate systems and
answer different questions, and using one for the other's job is a silent bug.

| stored | compared against | answers |
| --- | --- | --- |
| **`seq`** — the JetStream stream sequence of the last CDC message applied | the CDC stream's `state.first_seq` **and `state.last_seq`** | *"has the history I still need fallen off the back of the stream?"* — and *"did the stream restart under me?"* |
| **`lsn`** — the PostgreSQL WAL position of the last row applied | the manifest's `cutoff_lsn`, per event (legacy manifests only — `cutoff_seq` is the primary gate) | *"have I already got this row from the seed?"* |

**Gap detection uses `seq`, never `lsn`:**

⚠️ **Get this one wrong and nothing complains.** An `lsn` is a WAL byte offset in the
billions; a `seq` is a message count in the thousands. Compare a stored `lsn` against
`state.first_seq` and the test `mySeq < firstSeq` is false **every time** — so the client
concludes it has no gap, skips the re-seed it needed, and carries on applying CDC to a
replica that is missing everything which expired from the stream. No error, no retry, no
symptom until someone reads a row that was never written. This is the one bug in §5 that
produces permanent silent divergence rather than a stall.

```js
const { first_seq: firstSeq, last_seq: lastSeq } = streamInfo.state;
if (mySeq === 0                                  // never here
    || (firstSeq > 0 && mySeq < firstSeq - 1)    // the tail I need was retained away
    || mySeq > lastSeq) {                         // the stream RESTARTED under me
    // seeding is required
}
```

The third shape is what a **lost replication slot** looks like from a client. When
PostgreSQL invalidates the bridge's slot, the changes between the slot's last confirmed
LSN and the recovery were never published — and the stream's numbering shows no hole for
them. So the bridge, started once with `ZB_FEED_RESTART=1` after the slot is recreated,
restarts the feed: the CDC streams are recreated (numbering from 1), the chains are
rebuilt as fresh fulls, and every client's stored position is beyond `last_seq`. A
client that only checked `first_seq` would resume past the hole and never know.

`first_seq` is JetStream's own numbering — "the oldest message I still hold is #4711". Your
LSN is PostgreSQL's numbering. **There is no conversion between them.** To ask whether your
position has fallen off the back of the stream, you have to ask in the stream's coordinates,
which is what `seq` is for.

Two details that look like off-by-ones and are not:

* `mySeq === 0` is the fresh-client case: no history at all, so seed from the chain.
* `< firstSeq - 1`, not `< firstSeq`: if the stream's oldest is 100 and you hold 99, the very
  next message you need is 100 and it is still there — no gap. Only at 98 or below is
  message 99 genuinely lost.

**The per-event seed gate, after a chain.** The PRIMARY gate is in the stream's own
coordinates: the manifest carries `cutoff_seq` (captured before the build), and on that
stream every event with **`seq <= cutoff_seq`** is already in the seed — drop it. `<=` is
safe here precisely because `seq` is commit-ordered: no in-flight transaction can land
below the cutoff.

⚠️ **Do not gate data on `lsn` when `cutoff_seq` is available.** LSNs are not monotonic
in delivery order — a transaction that begins before the chain build and commits after it
delivers late carrying a *lower* lsn, and an lsn gate silently drops it even though the
chain never contained it (measured; `cutoff_seq` is the fix). For a legacy
manifest without `cutoff_seq`, gate with **strictly less-than** on `cutoff_lsn` — `<=`
loses exactly one row per seed, because the watermark is taken at the build's BEGIN and
the next commit is stamped with *that same LSN* (measured: watermark `25472600`, first
post-seed event `25472600`). And anchor that lsn ONLY to a value a seed set — never to a
schema event's lsn, which a bridge restart advances to the WAL head and which would then
eat every event the new bridge replays (measured).

The boundary tie breaks by cost either way: re-applying a seeded row is a free idempotent
upsert; dropping an unseeded one is permanent.

⚠️ **Gate on the column set, not on the LSN.** The LSN tells you *where you are*; the
column set tells you *whether you can proceed*. Blocking whenever
`event.lsn > schema.lsn` would stall permanently during quiet periods, because most
rows legitimately carry an LSN newer than the last DDL. Use `lsn` for ordering and
staleness reasoning; use the column set as the gate.

⚠️ **The race is asymmetric.** Only one direction needs handling:

| local arrival order | consequence |
| --- | --- |
| new-shape row **before** schema | row has a column the local table lacks → **must hold** |
| schema **before** old-shape rows | rows omit the new column → insert fine, column takes NULL |

An INSERT with *fewer* columns applies cleanly to a table that has more.

### Applying schema changes

Prefer **additive** migrations (`ALTER TABLE ADD COLUMN`) so local rows survive.
Rebuilding on every schema push wipes the replica, which both loses data and hides
loss — "the client survived" becomes trivially true.

⚠️ **A removed column does NOT require discarding local data.** SQLite has
`ALTER TABLE DROP COLUMN` (3.35+) and `RENAME COLUMN` (3.25+); PostgreSQL supports
considerably more. Most schema changes apply in place:

| change | action | local rows |
| --- | --- | --- |
| column added | `ADD COLUMN` | preserved |
| column removed (plain) | `DROP COLUMN` | preserved |
| column removed (PK / UNIQUE / indexed) | SQLite refuses → rebuild | preserved, if you copy |
| type change | SQLite cannot → rebuild | preserved, if you copy |

And **"rebuild" must mean recreate-and-copy, not `DROP TABLE`**:

```sql
CREATE TABLE t_new (...);
INSERT INTO t_new (common) SELECT common FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
```

Everything the two schemas share survives. A schema change should therefore
**never** trigger a re-seed — re-seeding is for a CDC gap (§6), not for DDL.

⚠️ Re-seeding here is wasteful rather than dangerous, and that is worth knowing before you
optimise: it replays the whole chain for a table whose data the in-place migration
already preserved. The data would be correct — just paid for twice.

A **`RENAME COLUMN`** arrives with the `renamed` hint (§3): apply it as a local rename
*before* diffing the column lists and the column's values survive. A client that ignores
the hint reads the rename as drop-plus-add and loses that column's values.

---

## 6. Seeding — generation chains ✅

Seeding gives a fresh or fallen-behind client its starting point. Postgres is never
queried per consumer: `generation_producer.zig` builds one chain per (tenant, table) and
publishes it to object storage, and clients only ever read what is already built.

A chain has **three levels**. A returning client walks the shortest prefix that reaches
where it stands, so what it pays is proportional to how long it was away — not to the
size of the table.

### The three levels

| level | object | what it carries | cut |
| --- | --- | --- | --- |
| **base** | `T-gN-full` | every live row; tombstoned rows left out | rarely, in the background — see below |
| **checkpoint** | `T-gN-ckpt` | every row that moved since the previous checkpoint (or since the base), **tombstones included** | every `GENERATION_CHECKPOINT_SECONDS`, in the background lane |
| **delta** | `T-gN-delta` | every row that moved since the previous cut, **tombstones included** | every `GENERATION_CADENCE_SECONDS`, with the cut |

The manifest names the base `full`; a client accepts `base` as a synonym for that field.

A base is a **reload**: applying it is `DELETE FROM` + replay, because it is the only
level that says what no longer exists — by leaving it out. A checkpoint and a delta are
**repairs**: version-guarded upserts, plus a delete by key for every row whose tombstone
column is set. Nothing but a base ever empties a table.

`GENERATION_CHECKPOINT_SECONDS=0` turns the middle level off, and a chain is a base and
its deltas. The level is only worth cutting for a table that has rows to cut it from: a
table under `min_checkpoint_rows` (100 000, read from the collector's `n_live_tup`,
which is 0 until the first `ANALYZE`) keeps to two levels.

### When a base is built

A delta suffices while nothing but versions moved. Whatever the counts say, the producer
builds a base when:

* the chain has no base inside the kept window;
* hard deletes moved (`n_tup_del`) — a delete that left no tombstone is visible only as
  an absence, and only a base states absence;
* the table was truncated (its `relfilenode` moved);
* the catalogue's `seed_epoch` moved since the last generation;
* the table's column shape (the `name:type` list, recorded per generation as
  `col_shape`) moved — a chain object names its columns, and a base built before a
  `DROP`/`RENAME`/re-type would ask a replica for a column it no longer has.

One more rule asks for a base at any time, and it is an economy rather than a
correctness debt: **when a delta would carry more than half the table**, a base carries
each row once where a burst of re-stamped rows would otherwise sit in every delta of the
burst. That base goes to the background lane and the cut publishes its delta alone.

With the middle level on, one rule decides the *routine* rebuild: **a base is rebuilt
when the checkpoints above it weigh more than it does** (`GENERATION_BASE_REBUILD_PERCENT`,
100 by default, comparing the stored bytes of the objects). Past that bar a returning
client pays more walking the checkpoints than reloading, so the lane cuts a new base and
everything below it is pruned.

Generation *count* does not force one while the middle level works:
`GENERATION_CHAIN_DEPTH` rotates a base in only when the lane has **stalled** — no
checkpoint above the base at all. A table whose checkpoints keep coming is rebuilt by
weight, not by age.

A (tenant, table) that left the publication has its chain swept on the next tick —
objects, manifest, bookkeeping — so a table re-created under the same name starts at g1.
A client reading a chain object that names a column it lacks treats it as "predates the
schema" and waits for the next base.

### A base can sit behind newer deltas

A base forced by the rules above is built with the delta of the same generation, from one
snapshot. The routine base is not: it is built in the background while deltas keep being
cut (`GENERATION_ASYNC_FULLS`, on by default), because a base takes seconds and the cut
must stay fresh while the stream prunes. Checkpoints are cut in that same lane, for the
same reason.

* The background base takes its snapshot right after the newest generation, call it L,
  and is attached to L when it is done. By then the manifest may list deltas above L. The
  manifest's `full.gen` is L and `full.cutoff` is L's cutoff.
* The base's rows can be newer than that cutoff. A client applies the base, then
  **every checkpoint and every delta with a gen above `full.gen`**. Those cover everything
  after L's cutoff, so nothing is missed; the rows they repeat are version-guarded upserts
  and deletes by key, so nothing goes backwards.
* The routine base also waits while the stream has less time left than three builds of the
  table's base (`GENERATION_DEFER_FULLS`), up to 4 × `GENERATION_CHAIN_DEPTH` generations.
  The kept window then stretches back to that base, so a chain can list more than
  `GENERATION_CHAIN_DEPTH` deltas.

### Why a delta reaches back before its own cut

A cut's `now()` is the *start* of the producer's transaction, so a transaction that began
before the cut and committed after it carries versions **older than the cut** — rows the
next delta would skip if it started at the previous cutoff. Each generation therefore
records `open_xact_floor`, the oldest transaction open at the cut
(`zebridge_oldest_open_xact()`, SECURITY DEFINER), and the next delta reads from that
floor rather than from the cutoff. On an edge-writable table the bound is lowered further,
to the cut minus the version tolerance, since a client's clock may trail the database's.

The direction is always **overlap, never a gap**: a delta may repeat rows a previous one
carried, and repetition is free — every row is a version-guarded upsert or a delete by key.

### The storage architecture

| | where | why |
| --- | --- | --- |
| **Manifest** | `generations` KV, key `<tenant>.<table>` | One small JSON document naming the chain: the base, the checkpoints, the deltas, the cutoff. Last-value-per-key makes discovery one read. |
| **Objects** | `gen-<tenant>` object store | The payloads: MessagePack rows **in primary-key order** in a **zstd frame** — detected by the standard 4-byte magic (`28 B5 2F FD`), never by a manifest field; an object without the magic is plain MessagePack. Chunked by the object store itself (128 KB): no NATS `max_payload` limit applies to a seed. |

⚠️ **Every level is written as a stream** — COPY reads, MessagePack encodes, zstd
compresses and the object store uploads, all at once, so the producer never holds a whole
table in memory. A streamed frame does **not state its content size**: a reader must not
size its output buffer from the frame header. Stream the decompression, or grow the
buffer and retry.

### The manifest

A tenant with no rows for a table still gets a manifest (an explicit empty base), so a
client can tell "empty" from "not built yet".

```json
{
  "gen": 412,
  "seed_epoch": 3,
  "bucket": "gen-acme",
  "cutoff_seq": 9812774,
  "cdc_stream": "CDC_acme",
  "cdc_stream_created": "2026-09-17T05:12:40.118Z",
  "cutoff_id": "<the Nats-Msg-Id at cutoff_seq>",
  "shared_cutoff_seq": 4410387,
  "shared_cdc_stream": "CDC_PUBLIC",
  "shared_cdc_stream_created": "2026-09-17T05:12:39.902Z",
  "shared_cutoff_id": "<the Nats-Msg-Id at shared_cutoff_seq>",
  "gc_watermark": "2026-09-17 06:31:02.114+00",
  "deletes": "tombstoned",
  "cutoff_version": "2026-09-17 07:44:51.201+00",
  "cutoff_lsn": "5/E018960",
  "version_column": "updated_at",
  "full": { "gen": 370, "object": "orders-g370-full", "cutoff": "2026-09-17 06:02:10.880+00" },
  "checkpoints": [
    { "gen": 395, "object": "orders-g395-ckpt", "lower": "2026-09-17 06:02:10.880+00",
      "cutoff": "2026-09-17 06:32:11.004+00" },
    { "gen": 409, "object": "orders-g409-ckpt", "lower": "2026-09-17 06:32:11.004+00",
      "cutoff": "2026-09-17 07:02:12.550+00" }
  ],
  "deltas": [
    { "gen": 411, "object": "orders-g411-delta", "prev_cutoff": "2026-09-17 07:02:12.550+00",
      "cutoff": "2026-09-17 07:29:50.700+00" },
    { "gen": 412, "object": "orders-g412-delta", "prev_cutoff": "2026-09-17 07:29:50.700+00",
      "cutoff": "2026-09-17 07:44:51.201+00" }
  ]
}
```

| field | what it is |
| --- | --- |
| `gen` | the chain number of the newest generation |
| `seed_epoch` | the catalogue's `seed_epoch` this chain was built under — a client whose descriptor says more waits for the next build |
| `full` | the base: `object`, the `gen` it is attached to, and its `cutoff` |
| `checkpoints` | the checkpoints **above the base**, oldest first: `object`, `gen`, `lower` (where its window starts), `cutoff` (where it ends) |
| `deltas` | the deltas, oldest first: `object`, `gen`, `prev_cutoff`, `cutoff` |
| `cutoff_version` | the row-timestamp watermark of the newest cut |
| `cutoff_lsn` | its lsn |
| `gc_watermark` | the sweeper's floor: nothing soft-deleted before this is still guaranteed to exist (§7.5). It travels in the manifest because a returning client's own copy of the watermark row is as old as the client — the first planning rule needs the current one. |
| `deletes` | `"tombstoned"` only when the table is under the soft-delete guard: every DELETE becomes a tombstone, and only the sweeper deletes rows physically. Absent otherwise. A delta carries tombstones but never an absence, so a client takes a chain in place of CDC only when this is present (§6, the delta path). |
| `cutoff_seq` + `cdc_stream` | the splice point: that stream's `last_seq`, captured *before* the build's REPEATABLE READ transaction begins |
| `cdc_stream_created` | the `created` timestamp of the stream incarnation `cutoff_seq` was read on. A client gates CDC events on `cutoff_seq` only while it reads that incarnation: a stream deleted and recreated restarts its numbering, and a manifest cut before that must seed but gate nothing until a newer generation |
| `shared_cutoff_seq` + `shared_cdc_stream` + `shared_cdc_stream_created` | a tenant table's second splice point. Its open-tenant rows ride `CDC_PUBLIC`, not `CDC_<tenant>`, and the chain carries them too: this is `CDC_PUBLIC`'s `last_seq`, read with `cutoff_seq`. Absent on public tables and on the open tenant's own chains |
| `cutoff_id`, `shared_cutoff_id` | the `Nats-Msg-Id` of the message at each cut. Another message there, or none, means NATS lost acknowledged writes and reused their numbers. A client compares before it seeds (it refuses the chain and waits for the next) and, having seeded, at its next connect (it resets its position). The bridge compares at each generation tick and replaces the chain with a full. Absent when the cut names no message |

Everything at or below `cutoff_seq` on that stream is in the chain; everything above it is
not. The direction is overlap-never-gap: a transaction still in flight when the chain was
built shows up as a duplicate to absorb, never as a hole. (`lsn` cannot do this job — it
is not monotonic in delivery order, §5.)

```sh
> nats kv ls
╭──────────────────────────────────────────────────────────────────────────────────╮
│                                 Key-Value Buckets                                │
├─────────────┬─────────────┬─────────────────────┬─────────┬────────┬─────────────┤
│ Bucket      │ Description │ Created             │ Size    │ Values │ Last Update │
├─────────────┼─────────────┼─────────────────────┼─────────┼────────┼─────────────┤
│ generations │             │ 2026-09-01 02:28:56 │ 8.8 KiB │ 27     │ 1h56m4s     │
│ tenants     │             │ 2026-08-25 18:17:37 │ 12 KiB  │ 118    │ 1h53m1s     │
│ schemas     │             │ 2026-08-25 18:17:37 │ 156 KiB │ 257    │ 1h52m48s    │
╰─────────────┴─────────────┴─────────────────────┴─────────┴────────┴─────────────╯
> nats kv ls generations
# every key of the bucket 'generations'

> nats kv get generations _default.test_types --raw
# the manifest for that (tenant, table)
```

### Planning a chain

A client holds one watermark per (table, tenant): the `cutoff_version` it last applied.
The plan is decided from the manifest and that watermark alone, in this order — the first
rule that matches wins.

1. ⚠️ **Older than the `gc_watermark` → the base.** If the watermark is below the
   manifest's `gc_watermark`, a row deleted while this client was away may have had its
   tombstone **reaped**: no checkpoint and no delta still carries that delete, and nothing
   incremental can remove the row from this replica. Reload. This rule runs *first*,
   before any arithmetic on cutoffs.
2. **The deltas reach the watermark → the deltas alone.** They reach it when the oldest
   applicable delta's `prev_cutoff` is at or below the watermark; when no delta is newer
   than the watermark, the base must not be newer than it either (a chain rebuilt from g1
   after a feed restart is not "already applied", it is unreachable).
3. **A checkpoint covers the absence → checkpoints, then deltas.** If the oldest
   checkpoint's `lower` is at or below the watermark, apply every checkpoint whose
   `cutoff` is above it, then the applicable deltas. Overlap between the two is harmless,
   so the rule is "everything newer than the watermark", not "exactly the hole".
4. **Otherwise the base**, then every checkpoint and every delta above `full.gen`.

A client with no watermark at all (a fresh replica) takes rule 4.

### Applying a chain

1. **Read the manifest.** No manifest, or no base object → the table has no chain yet (the
   ordinary case is a table enabled between two cadence ticks). Poll — the producer builds
   every cadence. Bound the wait (`GENERATION_WAIT_MS`) and mark the table failed rather
   than following CDC unseeded: an unseeded table that follows CDC diverges silently,
   which is strictly worse than being visibly absent.
1. **Plan** with the four rules above.
1. **Apply each step in order.** A checkpoint and a delta are idempotent: upsert every
   live row under the version guard, delete by key every row whose tombstone column is set.
1. **A base step is `DELETE FROM` + replay, in one transaction.** Two rules make that
   destruction safe:
   * ⚠️ **Never apply a base whose `cutoff_seq` is below the replica's stored position for that stream.** Such a chain predates rows CDC already delivered and will never re-deliver; refuse it and wait for the next cadence build.
   * The DELETE shares the transaction with the rows, so a crash mid-apply cannot leave an empty table.
1. **Record the cutoff** (`cutoff_version`/`cutoff_lsn`) as the new watermark, and anchor the seed gate: on the manifest's `cdc_stream`, drop CDC events with `seq <= cutoff_seq` — they are in the chain. ⚠️ The lsn fallback (a manifest without `cutoff_seq`) must anchor only to a lsn a SEED set — never to a schema event's lsn, which a bridge restart advances to the WAL head and which would then eat every event the new bridge replays.

If an object 404s mid-walk (pruned under you), re-read the manifest once and restart from
*its* base — overlap, never a gap.

### What the producer keeps

With the middle level on, retention follows the **levels**, not a count of generations:

* the newest base is kept, and everything older than it goes;
* checkpoints are kept from that base on — they are how a returning client walks the
  distance the deltas no longer cover;
* a delta is kept only above the newest checkpoint: below it the checkpoint carries the
  same rows in one object.

⚠️ A pair whose lane has **stalled** keeps its deltas. With no checkpoint above the base
there is nothing to prune down to, and pruning to a checkpoint that never came would
strand every returning client on the base.

Retiring and deleting are two steps. A retired generation (`retired_at`) leaves the
manifest at once, so no new client is sent to it; its objects survive
`GENERATION_RETIRE_GRACE_SECONDS` — long enough for a client mid-walk to finish — and the
newest `GENERATION_RETIRE_WINDOWS` retirements are kept whatever the clock says, so the
grace cannot let a slow store fill the disk.

⚠️ **The sweeper's window must outlive what the chain promises.** A client catching up
through checkpoints needs every tombstone inside the window it walks, so `GC_THRESHOLD_MS`
must exceed `2 × GENERATION_CHECKPOINT_SECONDS` (or, with the middle level off,
`GENERATION_CHAIN_DEPTH × GENERATION_CADENCE_SECONDS`). `bridge --diagnose` refuses a
configuration that breaks this, and the boot warns.

### A client slower than the source

The stream carries **history** — every event; the chain carries **state** — each row once
per window. A client that cannot apply events as fast as the source emits them
**converges through the chain and cannot stay on the stream**: it re-seeds from the
checkpoints and deltas, lands at most a cadence or so behind, attaches at `cutoff_seq`,
drifts, falls off the stream's window, and re-seeds again. Its staleness is bounded; its
lag on the stream is not. That is the contract — not "keeps up".

What decides whether even the chain converges is one ratio: the client's **bulk apply rate
against the rate of distinct rows changed** per window. Measured on the reference clients:
a chain object applies at ~90,000 rows/s (sorted inserts into an empty table); CDC upserts
on a 1.2M-row replica land ~24,000 rows/s with one message per transaction and ~59,000
with fifty, which is why both clients commit up to 20,000 events per transaction; a single
client stays live up to ~60,000 events/s (TypeScript and libzb alike, into SQLite; libzb
into DuckDB, whose CDC lands as set-based upserts, to ~36,000). At 100,000 events/s
the producer's cuts carried ~65,000 distinct rows/s,
so the chain converged while the stream could not; an insert-only load at that rate would
be 100,000 distinct rows/s and nothing would.

⚠️ **The bridge's rate is the aggregate; a client's rate is its slice.** A phone reads
`CDC_<tenant>`, so the number to size a client against is the churn of *its* tenant and
tables, not the bridge's total. The producer's 100,000 events/s stamp says the chain stays
fresh while PostgreSQL floods — it is a promise about the producer, never about a client.

### The Connection Flow (Resolving the Gap)

Run on every connect and reconnect, once **per stream** the client reads, not once
overall. A consumer's tenant-scoped tables live on `CDC_<tenant>`; its public tables on `CDC_PUBLIC`. These are independent streams with unrelated sequence numbers — a consumer reading both tracks two independent gap decisions, not one.

#### Step 0: know your tenant

Everything below needs a tenant token to build subject and bucket names. A client holds only its principal ID (issuing that ID is a separate, out-of-scope bootstrap problem — assume the client already has it), and resolves its tenant by asking NATS:

```
tenant ← KV.tenants.get(<principal>) or `nats kv get tenants <principal>`
```

This reads `$KV.tenants.<principal>` — the principal's memberships as a JSON array,
sorted, `["acme","globex"]`, populated live from `zebridge_user_tenants` over the WAL
(mirroring exactly how `$KV.schemas` is kept current from DDL, §3). A principal belongs
to one or more tenants; the bridge mirrors `zebridge_user_tenants` and writes the whole set on every
change. An INSERT adds a membership, a DELETE removes one and republishes the smaller
set; the LAST membership deleted purges the key and publishes the ban
(`mutation_ack.<principal>.revoked`), so a revoked principal resolves to no mapping —
the open tenant — on its next connect. The first membership given back lifts the ban
(the bridge purges that subject from `VERDICTS`, at boot too for a re-grant made while
it was down); a revoked KEY stays revoked in the account JWT.
**Resolved fresh on every connect, never cached client-side across sessions**: the
bucket is what lets a membership change take effect without restarting anything.

A running client subscribes to its verdict subjects, flushes the subscription, then reads its membership key. A notice on `mutation_ack.<principal>.tenants` asks it to read the key again. On the first private assignment it renews its credentials, reconnects on the existing handle and checks access to the private stream before seeding. The open tenant’s rows are included in the private seed.

libzb follows every tenant listed (zb-client-ts selects the first private membership, or the open tenant while it is the only membership): for each tenant-scoped table, one chain per
tenant (`$KV.generations.<tenant>.<table>`, bucket `gen-<tenant>`) seeded into the
same local table — every row carries its tenant column — and one `CDC_<tenant>`
stream per tenant on the tail. Watermarks are kept per (table, tenant), the seed gate
per stream. A client may also `join` and `leave` a tenant at runtime (libzb
`zb_client_join`/`zb_client_leave`): a join seeds the tenant's chains and opens its
tail, a leave deletes its rows, forgets its watermarks and position and closes its
tail. A join first asks the broker for the tenant's stream and is refused
(`JoinRefused`) when the credentials cannot read it, before the membership is taken.
A stream that becomes unreadable later — deleted, or no longer granted — is set aside
on its own: the client keeps serving its other streams, retries that one with a
doubling backoff (5 s up to 60 s), and names its tenant in the poll report
(`unreadable`) until it is readable again or left.
Whether a join is allowed is the JWT's decision — the mint tags every
row of `zebridge_user_tenants` for the principal (`tenant:<t>`, one tag each) and the role template expands to one grant
per tag — so a `client` principal joins by being re-enrolled after a row is added,
and a wildcard never works inside a tag: NATS wildcards are whole tokens, so
`tenant:r_*` expands to no valid subject and grants nothing. A tenant value is a
subject token, and `zebridge_user_tenants` and `zebridge_invites` refuse `.`, `*`, `>` and space. A tenant value is also at most `tenant_bytes` BYTES (`bridge --limits`: 128 with the pinned client library, 46 against one without the fork's subject-length patch; not characters, and no control character), refused by the tenant guard trigger in the database; a legacy row that gets past it is dropped by the bridge, counted (`bridge_dropped_events_total`), and builds no chain ([CLAUDE.md](CLAUDE.md#walls)).

A write must name its tenant when the principal belongs to several: the tenant guard
fills an omitted value only from a single membership and refuses the ambiguous case
(`check_violation`).

**A row's tenant never changes.** An UPDATE that moves a row to another tenant is refused (`check_violation`, trigger `zebridge_tenant_fixed_t`). The UPDATE would reach only the new tenant's stream, and the old tenant's deltas cannot see a row that is no longer its own: the old tenant's replicas would keep it as it was, and so would replicas seeded from its chain until its next full. A change of custody is a new row in the new tenant, for example a handover table with one row per tenant holding its part of a shipment. One exception: a value that was never a usable tenant (a legacy row the bridge dropped) is corrected by an UPDATE, since no replica holds it.

The NATS grant on this key is scoped to the client's own principal (`$KV.tenants.alice`, never a wildcard) ➡ a leaked credential discloses only that principal's own tenant.

A client with no tenant-scoped tables skips this step: its reach is `CDC_PUBLIC` only, and every `<tenant>` token below is the fixed `OPEN_TENANT` value.

#### The Gap Rule, per stream

The client durably stores one position per stream — `stored_seq[stream]`, the highest
JetStream sequence it has accounted for on that stream — and compares it against the
stream's `first_seq`:

* `stored_seq == 0` (first run) or `stored_seq < first_seq - 1` (the stream pruned past the stored position) → **gap** on that stream.
* Otherwise resume that stream from `stored_seq + 1`.
* **Live, too.** Stream sequences are contiguous and a tail reads the whole stream, so the next delivered sequence is `stored_seq + 1`. A delivered sequence beyond that means the stream pruned under the consumer (a host that did not poll, a tab throttled in the background): the server continues from the oldest message it holds and says nothing. The client treats it as the gap above, taken at once — the position stays below the hole until the re-seed lands.
* **A chain older than the stream cannot splice.** If the newest manifest's `cutoff_seq + 1 < first_seq`, the events between the cutoff and the stream's oldest message are gone; the client says so and waits for the producer's next generation rather than seed and read past the hole. The same holds for a tenant table's `shared_cutoff_seq` against `CDC_PUBLIC`.
* **Where a gapped stream resumes** comes from what the chains proved on it: each table that depends on the stream contributes its cut there — `cutoff_seq` when the stream is the table's own route, `shared_cutoff_seq` when it is `CDC_PUBLIC` and the table is tenant-scoped. If the stream pruned (`first_seq > 1`), every cut must reach `first_seq - 1`, else the stream stays blocked until the next generation. Otherwise resume at the lowest cut; the seed gate drops what the chains carried. A tenant table's client therefore holds a real position on `CDC_PUBLIC` from its first seed, and a later connect finds no gap there.
* **A reseeded table rewinds its other streams to its cut.** A gap on a tenant table's shared stream reseeds the table, but its own stream may have no gap and a position past the chain's cut. The chain just replaced the rows with their state at the cut, so the events the client had applied after it, deletes included, must replay: that stream rewinds to the cut, if it still holds the messages after it. Whatever tails were open stop before a chain is applied, so no event lands between the chain's rows and the replay.
* **A reconnect may take the chain instead of the CDC backlog** (the delta path). When a client returns with no gap on a stream, the chain's deltas often carry the same changes as the CDC up to the chain's cut in a fraction of the bytes. The client decides per stream, before fetching any object, with the same rule whether it is connected to the hub or to a seeding leaf. Every table that depends on the stream must be eligible: the manifest states `"deletes": "tombstoned"`, the chain's cut is ahead of the stored position, no base is newer than the replica's watermark, and the plan from the watermark holds deltas only. The deltas must also be under half the estimated backlog: the sequence distance to the lowest cut, times the share of the stream's messages the client's filter matches, times the stream's average message size. When the stream qualifies, the chains are applied with the tails stopped. Only after they applied does the stream move forward to the lowest cut; the CDC after it replays as usual. If one table declines, nothing is fetched for that stream and it keeps its position. A chain that fails to apply also leaves the position where it was. Steps already applied are version-guarded, so the replay converges.

The bridge keeps every CDC stream for at least two generation cadences (`CDC_MAX_AGE_SECONDS`, three by default): a gap re-seeds from the chain and resumes at the newest manifest's `cutoff_seq`, at most one cadence old, so the splice point is still in the stream. A stream that pruned harder than that (a size valve, a purge) leaves a chain that predates it; the client then waits for the next generation rather than resume past the hole.

⚠️ **The position is per stream, never per table.** Indeed, a per-table check hits the "abandoned table paradox": a table that never changes falls behind the stream's horizon and looks gapped forever. One stream position covers every table the stream carries, including the ones that have not changed in months.

⚠️ **Re-seeding is SCOPED.** A gap on one stream re-seeds only the tables *routed* to
that stream (a table's route is its effective tenant's CDC stream), plus any table with no generations watermark at all (never seeded: a brand-new replica, or a table enabled between connects). Every other table resumes untouched — a mobile client reconnecting with one stale stream must not rebuild its whole replica.

```mermaid
flowchart TD
    T["tenant ← KV.tenants.get(principal)<br/>(skip — use OPEN_TENANT — if public-only)"] --> A[connect]
    A --> B["schema ← KV.get(table)<br/>migrate local in place"]
    B --> C{"per stream (CDC_&lt;tenant&gt;, CDC_PUBLIC):<br/>stored_seq[stream] &gt; 0 AND<br/>&gt;= first_seq(stream) - 1 ?"}
    C -->|yes| Z["resume that stream from<br/>stored_seq[stream] + 1"]
    C -->|"no — first run, or gap"| D["for each table ROUTED to this stream,<br/>plus never-seeded tables:<br/>apply the generation chain (§6)"]
    D --> Z
    Z --> Y["per-event (§5), gated by:<br/>seq &le; cutoff_seq <br>on the seed stream"]
```

In pseudocode:

```python
tenant = kv.tenants.get(principal) if reads_tenant_scoped_tables else OPEN_TENANT

gapped = set()
for stream in streams_this_client_reads:          # CDC_<tenant>, and/or CDC_PUBLIC
    local = stored_seq[stream]                     # durable, advanced per applied batch
    if local == 0 or local < stream.first_seq - 1:
        gapped.add(stream)

to_seed = {t for t in tables
           if route(t) in gapped or t has no generations watermark}

for table in to_seed:                              # concurrently — one table's failure
    apply_chain(tenant_for(table), table)          # is one table's failure (§6 above)

for stream in streams_this_client_reads:
    consume from stored_seq[stream] + 1
    # per batch: apply / gate (seq <= cutoff_seq) / hold (FK parent missing, durably)
    # then persist stored_seq[stream] = max seq in the batch
```

**Notes that matter for a correct port:**

* ⚠️ **Resolve tenant before constructing any name below.** Every `<tenant>` token in `cdc.<tenant>.>`, `$KV.generations.<tenant>.<table>` and `gen-<tenant>` is the value from Step 0 — never a build-time constant, and never derived from data already in the local replica (this is circular).
* ⚠️ **Chains are tenant-keyed, not principal-keyed.** A chain is shared by every principal in a tenant; the manifests of tenant-agnostic tables live under the open tenant, so every principal converges on one shared entry.
* ⚠️ **`stored_seq` advances on accounting, not only on application.** An applied event is in the tables; a gated one is provably in the seeded chain; a held one is durably in the FK inbox. All three account for the message — persist the batch's max seq after processing it. A position that only advances on the applied path reads as a permanent gap for a stream whose traffic was 100% gated or held, and re-seeds on every connect.
* ⚠️ **Never let a full move a table backwards** — the `cutoff_seq >= stored_seq` rule in "Applying a chain". A chain older than the replica is not a baseline, it is a regression.
* A schema change **never** triggers this flow. Migrations apply in place (§5); re-seeding is for a CDC gap only.

### Resuming in practice

Keeping the sequence client-side allows **ephemeral** consumers. A durable consumer would have NATS track the position server-side, but that is per-client state on the server — thousands of mobile clients means thousands of consumer objects to create, leak and expire. Client-stored position keeps the server stateless.

---

### Chain values converge with CDC values

Chain rows and CDC values come through the same decoder: the producer reads its rows with `COPY (…) TO STDOUT (FORMAT binary)` and decodes them with the `pgoutput` binary decoder, so a value has one wire shape whichever path carried it — integers and floats as numbers, `timestamptz` in the wire form (`2026-01-01T00:00:00.000000Z`), everything else as strings.

Two consequences worth knowing:

* `NUMERIC` is rendered to its **stored scale** (`dscale`), the digits PostgreSQL itself prints, so `numeric(20,8)` holding `0.1`
  arrives as `0.10000000` and `1.5` stored with scale 1 arrives as `1.5`. This matters because
  NUMERIC maps to SQLite **TEXT** (§3), and in TEXT `'0.1000' = '0.10000000'` is false.
* Arrays arrive as JSON text, as on CDC (§4).

**Unsupported column types are refused, not guessed.** Extension and user-defined types get per-database OIDs, so they can never be constants in the decoder.
`pg_type.typtype` decides what happens:

| typtype | example | behaviour |
| --- | --- | --- |
| `e` (enum) | `CREATE TYPE mood AS ENUM (...)` | ✅ passes through — Postgres sends enum **labels as text** in binary |
| `b`, from a supported extension | PostGIS `geometry`, `geography`; pgvector `vector`, `halfvec`, `sparsevec` | ✅ carried as bytes, `BLOB` in the replica (see below) |
| anything else | `hstore`, composite, range | 🔴 refused, naming the column and OID: CDC **suspends the table** (§3) and the producer skips it |

The refusal exists because the alternative was observed in practice: an `hstore` column
was emitting its binary wire form — `\0\0\0\1\0\0\0\1k\0\0\0\1v` — as a string value
behind nothing but a warning. Plausible-looking, entirely wrong, and undetectable
downstream.

CDC cannot query the catalog on the replication hot path, so the **DDL event carries `oid` and `typtype` for every column** and the bridge keeps an OID → typtype registry. That registry needs no invalidation: a type's OID lives as long as the type, so dropping and recreating one yields a *new* OID on a *new* DDL event. Tables that have had no DDL since startup are covered by the boot schema pass.

A column Postgres sends in **text format** is never affected: the bytes are already its text output, so no OID knowledge is needed and none is required.

The CDC decoder is handed the same registry: a `RELATION` message carries OIDs and no `typtype`, so the decoder looks each OID up and refuses what the registry does not know as an enum, suspending the table (§3) rather than emitting bytes that look like a value.

---

## 7. Writing from the edge — stream `MUTATIONS` ✅

> ✅ **Implemented and verified against a running stack:**
> the principal is a subject token the broker vouches for and RLS resolves (`scripts/scenarios/credentials.py`), every write receives a definitive reply (§7.4b, `replies.py`), and last-write-wins, version clamping and tombstones are each covered by a scenario (`mutate.py`, `clamp.py`, `reaps.py`, `guards.py`, `writable.py`).

### Why reading is nearly free and writing is not

Reading this protocol, the asymmetry is the first thing to explain. §3–§6 ask a client for perhaps five rules. §7 asks for most of the rest of this document. This happens because the two sides are solving different problems.

**Reading, PostgreSQL has already decided.** Every event is a fact that happened, in an order that is already fixed, delivered by a broker that keeps order and retention. The client applies it. The only rules that remain are the ones NATS itself imposes: the history is finite (so detect a gap, §5), and delivery is at-least-once (so be idempotent, §8).

**Writing, nothing has been decided yet.** A client is *proposing* a change to a database that is the source of truth, shared with other writers, enforcing its own constraints — and it is proposing it across an asynchronous broker, with no transaction spanning the two and no connection to answer on.

⚠️ **So every rule in §7 buys back one thing an ordinary database connection gives you for free.** That is the whole list, and it is why it is as long as it is:

| what a DB connection gives you | what replaces it here |
| --- | --- |
| a transaction that serialises concurrent writers | a version column and last-write-wins (§7.3) |
| a sequence you can reach to allocate a key | a key the client mints alone (§7.2) |
| retries without repeating committed transactional effects | durable PostgreSQL receipts keyed by principal and original message ID (§7.4b); JetStream deduplication alone has a finite window |
| a return value | the verdict channel (§7.4b) |
| seeing a row deleted while you were away | tombstones and the GC watermark (§7.5) |
| a session identity the server already knows | the principal as a subject token the broker vouched for (§7.1) |
| a server that knows your schema | `zebridge_catalogue` and the write contract in the schema (§3) |

None of these is a preference. Remove any one and the failure is not an error — it is a replica that quietly stops matching the database, which is the failure this whole protocol exists to prevent.

**And the bill is opt-in.** A deployment that never grants edge writes never leaves the
five-rule world: no version column, no tombstones, no principal mapping — outbound replication only, and §7 does not apply to it. The rules arrive with the capability, and they are the price of *offline-capable writes onto an ordinary PostgreSQL schema*.
Give up either half of that and most of them disappear:

* a synchronous API in front of PostgreSQL needs none of this — and cannot accept a write from a client that is offline;
* CRDTs need no version column — and cannot replicate an ordinary schema, because every column has to become a CRDT type.

⚠️ The rigidity elsewhere has the same shape. The event ring is a **fixed** pre-allocated buffer because a dynamic one would allocate on the hot path; the cost is that a row wider than `BASE_BUF` cannot be carried at all, and the knob is memory ([OPERATIONS, Sizing the ring](OPERATIONS.md#sizing-the-ring)). Nothing here adapts to what arrives. That is the trade taken deliberately, and it is worth knowing which side of it you are on.

### 7.0 The rule everything else follows from

> **A client never writes. It asks, and state arrives through CDC.**

The write path carries a *request*. The replica is a projection of what PostgreSQL actually did, and the only thing that writes to it is the CDC applier. Nothing else
should ever write to a synced table — not the UI, not a migration, not a repair script.

That single constraint is what makes the edge safe, and it is worth being explicit about why, because it removes a class of work rather than adding one:

* **A forbidden write cannot produce forbidden state.** Authorization is enforced where the data lives. A refused mutation writes nothing, so it emits no CDC event, so the replica simply never changes. There is no phantom row to detect and no undo to apply — measured: a mutation to a table the writer has no grant on leaves the client with no row, no error, and no echo.
* **It holds against a hostile client, not just a buggy one.** A tampered payload, a forged `data` map, a client written by someone else — none of them can put a row into a replica that PostgreSQL did not emit. So the bridge does not have to defend the client from itself, and a client author cannot get this wrong by accident.
* **Two independent layers, each doing what it is good at.** NATS subject permissions decide *who may ask* (§7.1); PostgreSQL grants, constraints and the version guard decide *what actually happens*. Neither has to model the other, and a gap in one is not a breach of the other.

⚠️ **Optimistic apply is the one deliberate exception.** An optimistic apply writes a row PostgreSQL has not emitted — exactly what the rule forbids — so it is allowed only under three conditions, which the reference clients keep: the row's prior state is captured in the outbox entry (`before`, §7.1) in the same transaction as the apply; a refusal (`rejected`, `row_deleted`) reverts it; and only the CDC echo confirms it — the verdict is a signal, never data. A client that cannot keep all three should keep optimistic rows in a separate table and union them in a view, so "is this confirmed?" stays answerable by *where the row is*.

⚠️ **This is a guarantee about writes only.** Its mirror image is not free: a client reads every change of its tenants' streams and of the public one. Read authorization — which rows a principal may *receive* — is a separate problem this rule does not touch.

### 7.1 Subject grammar — the principal is a token, not a field

```txt
mutation.<principal>.<table>.<operation>      e.g. mutation.a3f9c1.users.insert
```

`<operation>` is `insert` | `update` | `delete` — the same verbs as `cdc.<table>.<op>`. The verb is a **subject token** so that "may create, may not delete" is expressible as a broker permission. ⚠️ **`insert` and `update` are different operations server-side** — an `update` on a missing key is `row_deleted`, never a creation; see §7.4.

**The principal is in the subject because NATS authorizes subjects, not payloads.** A client issued `publish: ["mutation.a3f9c1.>"]` physically cannot write as anyone else, and the bridge reading the principal off the subject is not trusting the client — it is reading a claim the broker already checked. An identity in the payload would be worth nothing, because the payload is whatever the client says it is.

The principal comes first so that a per-user grant is a single wildcard rule rather than one rule per table.

**The principal is the application's own internal user id** — the primary key of your users table, uuid or integer. ZeBridge neither issues nor validates it: authenticating a consumer and deciding what its id is are the application's business. ➡ The bridge only reads the token the broker already vouched for.

🔔 **The principal must be a legal NATS token**: ❌  no `.` , no space `' '`, no `*` nor `>` so:
➡ 🛑 An email address is therefore **not usable**,
❌ a **hash of an email is worse**: unsalted it is brute-forceable, and it inherits the email's mutability.

⚠️ **This is a provisioning rule, not a client one.** ❗️ A client cannot choose its principal at runtime — the broker's allow-list pins it (`publish: ["mutation.alice.>"]`), so the value is fixed when the account is created. Which means a bad one is a *deployment* mistake, and it fails at the far end where nobody is looking. Measured, publishing each as the principal:

| principal | what happens |
| --- | --- |
| `a b` (space) | the **publish is refused** — no PubAck. The only one the broker catches, and the only one the client learns about |
| `a.b` (dot) | publish **succeeds**. The subject now has five tokens, so the bridge reads it as `MalformedSubject`, dead-letters it, and logs *"no verdict is addressable"* — the reply subject is unusable too |
| `a*` / `a>` | publish **succeeds** and the write is attempted under that principal. But the reply subject `mutation_ack.a*.…` contains a wildcard, which is illegal to publish to, so the verdict fails with `InvalidSubject` |

In three of the four cases the write leaves the client, is correctly refused, and **the client is never told** — the reply channel is broken by the same character that broke the write. §7.1's outbox says "pop only on a definitive reply", so such a client retries forever against an account that can never answer it.

⚠️ Note what the last row implies: if that principal *were* mapped in `zebridge_user_tenants`, the write would **succeed** and the client still get no verdict — so this is not "invalid identities are rejected", it is "the reply channel silently stops working". 🔔 Validate principals when you create the account.

⚠️ **It must be immutable for the life of the account.** The same value ends up in four
places at once — the NATS credential, every subject the client publishes, the row-level
policy's column, and any mutation sitting in a client's outbox. Changing it orphans all
four, silently and at different times.

#### Two credential shapes, and only one needs an account

A consequence of putting the principal in the subject: **your users table becomes the
source of truth for NATS credentials.** Issuing a credential means minting one whose
publish permission is `mutation.<that user's id>.>`, so account creation and credential
issuance become a single flow, and the id must exist before the consumer can connect at
all.

But that is only true for consumers that *write*. The read path needs no identity:

| | subscribe | publish | needs an account |
| --- | --- | --- | --- |
| **read-only consumer** | `cdc.>`, `$KV.schemas.>`, its tenants' manifests by direct get (`$KV.generations.<tenant>.<table>`), the `gen-<tenant>` objects | — | **no** |
| **read-write consumer** | the same | + `mutation.<principal>.>` | yes |

So a deployment can offer local-first *reading* — schemas, chain seeds, live CDC into a
local SQLite — with a single shared credential and no user system whatsoever. Identity
is required only at the point where a client starts writing back, which is also the
point where "who is allowed to change this row" first becomes a question worth asking.

Worth designing for deliberately rather than discovering: it means the read path can
ship, and be demonstrated, long before authentication exists.

⚠️ **It is an application identity, not a PostgreSQL role.** The bridge issues
`SET LOCAL zb.principal = '<token>'` and row-level policies compare
`current_setting('zb.principal')` against an ordinary column. One database role,
any number of principals.

### The policy: last-write-wins on a version column

Concurrent writes are resolved by comparing a **version** — a column the table already
has (`updated_at` and friends), not one ZeBridge adds. The later *intent* wins, not the
later arrival: an edit made offline at 09:00 loses to an edit made at 10:00 even if it
reaches the server six hours later.

Two things follow, and they are the whole reason this section is long:

* **A client that does not implement the rules below does not get a weaker guarantee —
  it gets lost writes.** A mutation published while disconnected is discarded by the
  transport; a mutation whose reply is ignored is indistinguishable from one that was
  rejected. Neither is a conflict outcome. Both are silent data loss.
* **The version is the table's, not the message's.** A table without one is
  **outbound-only**: it replicates to clients and refuses their writes (§9).

### Client conformance

**MUST**

1. **Persist the outbox in the same database as the replica**, and write the optimistic
   local change and the queue entry **in one transaction**. Split them and a crash
   between the two leaves an edit the server will never hear about, or a queued intent
   the user cannot see. This is the client-side twin of the bridge's own rule: never ACK
   an LSN whose data has not reached NATS. **On disk when it returns:** until the verdict this
   is the only copy ([the durability contract](README.md#the-durability-contract)). In SQLite's
   WAL mode that is `synchronous = FULL` for this transaction, plus `fullfsync` on Apple
   systems; rows from the stream can stay on `NORMAL`, the stream sends them again.

   ```sql
   BEGIN;
     UPDATE users SET name = ? WHERE id = ?;              -- what the user sees
     INSERT INTO _zebridge_outbox (…) VALUES (…);          -- the intent to send
   COMMIT;
   ```

2. **Send in FIFO order, one outstanding at a time.** This is not about conflicts
   between clients — it preserves *your own* causal order. Create-then-rename sent
   concurrently can arrive rename-first.

3. **Stamp every mutation** with a `version` (see below) and a stable `msg_id`, so a
   retry is idempotent rather than a second write — ⚠️ **inside the stream's 2-minute
   duplicate window** (§2). A retry later than that is a new stream message with
   `duplicate: false`; only last-write-wins still protects the row.

4. **Pop the queue only on a definitive reply.** On timeout or transport error, retry —
   never pop on send, **and never on the CDC echo**: the change can be decoded while its COMMIT
   still waits for the synchronous standby. ⚠️ Popping on send loses the user's edit outright: if the publish
   did not reach the stream there is nothing left that remembers it, and no verdict will
   ever arrive to say so. The row simply stays as it was, and the client believes it wrote.

   | reply | client |
   | --- | --- |
   | `accepted` | pop |
   | `stale` | pop — do **not** hand-revert; the winning row arrives via CDC. An UPDATE is kept aside until that row is here (its version is above the refused stamp): resubmitted with a fresh stamp when the winner changed none of its columns, dropped and surfaced when they overlap (§7.6) |
   | `row_deleted` | pop, revert the local row to "deleted," and surface it to the user |
   | `revoked` | not a reply to a write: the ban. Published as `mutation_ack.<principal>.revoked` when the principal's last mapping is deleted, retained by `VERDICTS` until a mapping is given back or 2 h pass. Close the connection now, stay closed on reconnect (probe it by direct get before reading anything), answer `Revoked` to every call; leave the rows — the wipe is the application's explicit act. **Unless** the body carries `"purge": true` (`bridge --revoke --purge`): then close, delete the replica (and its `-wal`/`-shm`), and forget the stored identity. The same purge applies when `/renew` answers 403 with `"purge": true`, the channel that still reaches a device whose token NATS already refuses |
   | `tenants` | not a reply to a write: the principal's membership changed. Published as `mutation_ack.<principal>.tenants` after its `$KV.tenants.<principal>` value, with an empty body (`{"status":"tenants"}`). Read the key again; never settle a write with it. A reader of `mutation_ack.<principal>.>` that takes every message as a verdict must skip this subject |
   | `rejected` | pop, revert the local row to its pre-write state |
   | timeout / error | keep, retry (idempotent via `msg_id` for 2 minutes — §2) |

   `row_deleted` and `rejected` are the two replies with no correcting CDC event behind
   them — nothing changed server-side, so nothing will arrive to overwrite the optimistic
   guess. A revert is therefore the client's own responsibility, to two different targets:
   `row_deleted` reverts to "no row" (the row is confirmed gone; restoring old data would
   resurrect it), `rejected` reverts to whatever the row held immediately before this
   write (captured alongside the queue entry — see `_zebridge_outbox.before` below).
   Revert only if the row still shows exactly what this write applied; if something else
   — another client's CDC event, or a second write of your own — has touched it since,
   leave it alone rather than clobbering something more correct.

   The verdict and the revert are separate steps. A local foreign key can refuse the revert: a rejected parent cannot be removed while its child, written after it and still waiting for its own verdict, references it. So both client libraries move the refused write from the outbox to an undo queue (`_zbz_undo` in libzb, `_zebridge_undo` in zb-client-ts) in one transaction, and report the verdict once.

   An undo settles a whole row, not one write, because several writes of one client can be stacked on the same row (an INSERT and an UPDATE of it, both refused, must leave no row in either order). The row holds the client's pending writes on it (outbox) and its refused ones not yet undone (queue), in the order they were made (`created_at`, strictly increasing per client). Each write records, when it is made, whether the row it covers is the server's state rather than an overlay of the client's own earlier write: it is when no earlier write is on the row, or when the row no longer shows the latest one because CDC replaced it (`authoritative`). If the row still shows what the latest write applied, it is rebuilt from the before-image of the latest write that covered the server's state (no row after a `row_deleted`), the pending writes from there are applied again in order over fresh before-images, and the queued undos for the row go. A server value that landed between two refused edits therefore survives both. If it shows something else, a newer authoritative row has landed, and they go without a change. A full seed settles the queued undos of the rows it replaced: the seeded rows plus the pending writes are already the settled state.

   Accepted writes stop retransmission, but their rollback history is retained durably while another write on the same row is pending or owed. These records use mode `accepted` in the undo table; they do not count in `undoing` and are reclaimed when the row settles or a full replaces it. A rebuild replays them as confirmed writes, so rejecting surrounding edits cannot erase an accepted middle write, even after a restart. Ownership comparisons use the replica engine's column types. Pending UPDATEs are not replayed onto an absent reconstructed row. Accepted UPDATEs are not skipped: without enough known row data, the rebuild remains durably owed and requests authoritative recovery. The ledger's authoritative before-image is the baseline until CDC supplies newer information; separate baseline copies are materialized lazily for keys with outstanding history. Omitted UPDATE columns are merged from the newest trusted baseline or authoritative before-image, never from the displayed optimistic row; explicit NULL overwrites, and unknown omitted values request recovery. Whole CDC rows and deletes refresh that baseline even when they match an optimistic overlay, except for an own echo proven by both normalized version and configured writer identity on a single pending outbox entry. Baseline ordering survives reopening. A full refreshes the before-images before pending overlays are reapplied. A durable `UndoNeedsBaseline` reconciliation request uses the hub reseed and retained CDC suffix catch-up, including after reopening with an empty outbox; no additional mutation is required to start recovery, and the original verdict is not changed or repeated.

   An undo that would delete a row first checks the replica's physical incoming foreign keys. If `ON DELETE CASCADE`, `SET NULL` or `SET DEFAULT` would change another row, it rolls back and stays owed until those references disappear through their own verdicts or CDC. The check includes unfollowed child tables and composite or implicit primary-key references; a row referring only to itself is not collateral damage. The same rule applies to a temporary delete-and-reinsert during a row rebuild and to deletes replayed by that rebuild. Foreign-key enforcement and schema definitions stay intact. SQLite performs the check inside its writer transaction; PostgreSQL also locks the parent row before the check so a new reference cannot commit between the probe and delete. An unreadable or RLS-hidden dependency is not treated as absent.

   Each row's undo runs in its own transaction; one the foreign key refuses rolls back, stays queued, and is tried again after every later refusal, after any change CDC or a seed applies, and at each connect, so it survives a restart. The child's own `rejected` verdict, or its removal by CDC or a reseed, unblocks the parent's. The poll report counts the queued undos as `undoing`: an empty outbox does not mean a settled replica until it is 0.

5. **Treat the reply as a verdict, not as data.** State always arrives through CDC.
   Keeping one path for state and another for verdicts is what stops a client having two
   sources of truth.

6. **Check the GC watermark before flushing after a long offline period** — the one row of
   `zebridge_gc_watermark`, which arrives over CDC like any other table (§7.5). A queued
   mutation older than the watermark cannot be applied safely — the tombstone that would
   have overruled it has been reaped (§7.5). Drop it, revert its optimistic copy, and say
   the edit is lost. The bridge refuses such a write too (`rejected`,
   `PredatesGcWatermark`), against the current watermark, so a client that flushes before
   it has caught up gets a verdict instead of resurrecting a row; the client-side check
   saves the round trip.

7. **Collect the verdicts you missed before replaying anything.** A verdict is retained
   on `mutation_ack.<principal>.<msg_id>`, and the outbox knows every `msg_id` it awaits:
   one direct get, last-by-subject, per pending entry settles what was judged while the
   client was away (§7.4b). Replaying first costs a second write attempt per entry and,
   past the duplicate window, earns a `stale` for a write that was in fact accepted.

**SHOULD**

1. Apply optimistically, so the UI does not wait for a round trip through PostgreSQL.
2. Surface `row_deleted` to the user rather than silently discarding their edit — this
   is the one case where LWW cannot decide for them.
3. Bound the outbox, and tell the user when it stops draining.

#### Client bookkeeping tables

Six tables — a client has to track its resume position (two axes: a global LSN and a
per-stream sequence, §5), its seed watermarks, the events it is holding for a missing
parent, and its own unconfirmed writes — and none of that is something to invent per
implementation. All share the
`_zebridge_` prefix so none can ever collide with a genuinely replicated table of the
same name, and all belong in one init path, run before the connection opens — a resume
or a flush racing their own creation is a bug class with no reason to exist. The DDL
below is the SQLite spelling; a PostgreSQL replica uses `BIGINT` for the 64-bit columns
(LSNs, sequences, millisecond stamps), `BYTEA` for the blob and `BIGSERIAL` for the
inbox key — the storage adapter's dialect emits it (§10).

```sql
CREATE TABLE _zebridge_sync (
  id               INTEGER PRIMARY KEY,   -- one row, id = 1
  global_last_lsn  INTEGER,               -- highest LSN applied from any stream (§4)
  global_last_seq  INTEGER                -- unused
);

CREATE TABLE _zebridge_stream_seq (
  stream    TEXT PRIMARY KEY,             -- e.g. CDC_ACME, CDC_PUBLIC
  last_seq  INTEGER NOT NULL,             -- last JetStream sequence consumed on this stream
  created   TEXT                          -- the stream's creation time: a new one means it was recreated
);

CREATE TABLE _zebridge_outbox (
  msg_id     TEXT PRIMARY KEY,  -- the Nats-Msg-Id this mutation was sent with
  subject    TEXT NOT NULL,     -- mutation.<principal>.<table>.<operation>
  payload    TEXT NOT NULL,     -- the envelope (§7.2), JSON — replayed verbatim on reconnect
  tbl        TEXT NOT NULL,
  row_id     TEXT NOT NULL,
  before     TEXT,              -- the row's full prior state, JSON; null if this write is an INSERT
  created_at INTEGER NOT NULL,
  attempts   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE _zebridge_generations (
  tbl        TEXT PRIMARY KEY,      -- the seed watermark per table (§6): the last applied
  watermark  TEXT NOT NULL,         -- cutoff_version — deltas chain on cutoffs, never gens
  cutoff_lsn INTEGER NOT NULL,
  seed_epoch INTEGER NOT NULL DEFAULT 0,  -- the epoch seeded at (a re-seed raises it)
  seed_seq   INTEGER,               -- the chain's cut on its stream
  seed_stream TEXT,                 -- that stream
  shared_seed_seq INTEGER           -- the cut on CDC_PUBLIC for shared rows (GENERATION.md)
);

CREATE TABLE _zebridge_inbox (      -- the FK hold (§4): a child whose parent has not
  id       INTEGER PRIMARY KEY AUTOINCREMENT,  -- arrived, parked in the transaction that
  tbl      TEXT    NOT NULL,        -- failed it and replayed after later batches
  lsn      INTEGER NOT NULL,
  ev       TEXT    NOT NULL,        -- the event, JSON
  reason   TEXT    NOT NULL,
  held_at  INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE _zebridge_shape (      -- the shape each local table was built with, so a
  tbl        TEXT PRIMARY KEY,      -- migration can tell a key change from a type change
  key_shape  TEXT NOT NULL,
  type_shape TEXT NOT NULL
);
```

`global_last_lsn`/`last_seq` are what make a reconnect a resume rather than a reseed
(§5's `deliver_policy: StartSequence`/`opt_start_seq`). `before` is what makes a
`rejected`/`row_deleted` verdict revertible rather than merely loggable — captured in
the *same* transaction as the optimistic apply (rule 1), so it reflects the row as it
truly stood, not whatever the replica holds by the time the verdict arrives.

### 7.2 The mutation envelope

The subject says *who*, *which table* and *what operation*. The payload says *which row*
and *what values*. Nothing is carried twice — a payload that repeats `table` or
`operation` is not merged and does not override; those fields are read from the subject
and the payload copies are ignored.

```json
{
  "key":       { "id": 42 },
  "data":      { "id": 42, "some_text": "hello", "updated_at": "2026-08-17T17:02:09.151330Z" },
  "version":   "2026-08-17T17:02:09.151330Z",
  "client_id": "c-8f3a"
}
```

MessagePack, as everywhere else on the wire (§4).

| field | required | what it is |
| --- | --- | --- |
| `key` | always | Every primary key column, by name. It is the only source of the row's key: an INSERT stores the row under it, an UPDATE and a DELETE address the row by it. A **partial** key is refused rather than guessed: `ON CONFLICT` would otherwise match a different row than the client meant, and a DELETE would remove more rows than it asked for |
| `data` | insert, update | The row's other columns: all of them for an insert, the changed ones for an update. The key columns may be left out; a key column that is present must equal `key`, or the write is refused (`KeyChange`). Column names are checked against the catalog, which is the allowlist — an unknown name is refused and never reaches SQL. Ignored for `delete` |
| `version` | always | The value of *this table's* version column, as text, rendered exactly as CDC renders it (§7.3). Not a timestamp of your choosing, and not a field name you pick |
| `incarnation` | when the descriptor carries `incarnation` | The table incarnation the edited rows belong to (§7.8). The bridge checks it in the write's own transaction; a write of another incarnation is refused `TableIncarnationChanged`. Part of the payload, so a retry must send it unchanged: the same message ID with another value is a different write (`MessageIdReused`). Absent: not checked, as before stamps existed |
| `client_id` | should | Tiebreaker for equal versions (§7.3): on a table with a `tiebreak_col` the higher `client_id` wins and is stored in that column (§7.4, 2b). Must be **stable across restarts** — a value regenerated per page load also changes `Nats-Msg-Id`, so a mutation retried after a crash is deduplicated against nothing and applies twice |

**`msg_id` is a header, not a field.** Set `Nats-Msg-Id` on the message and JetStream deduplicates retries for you; a payload field named `msg_id` is ignored. The header is **required**. Under admission (`MUTATION_ADMISSION=1`), a write without one, or with an invalid one, is refused before it is queued: the error PubAck names the reason, `MissingMessageId` or `InvalidMessageId`. In direct mode, JetStream may already have acknowledged storing such a write; the bridge then refuses to execute it, dead-letters it, and sends no verdict, since a verdict is addressed by that very ID. A valid ID is 1 to 512 bytes with no `.`, `*`, `>` and no ASCII control or space byte (0x00–0x20, 0x7F); other bytes, UTF-8 included, are allowed. It ends the verdict subject `mutation_ack.<principal>.<msg_id>`. libzb and zb-client-ts send `zb1-t<created-ms>-<OPERATION>-<client_id>-<table>-k<n>-<key part>+…-<version>`, where `created-ms` is the bridge's clock in epoch milliseconds as the device estimates it, taken once when the write is made, and the `n` key parts follow the table's primary-key order. Each component is escaped separately: `A–Z a–z 0–9 _ :` pass, every other byte becomes `~` and two uppercase hex digits, so two different writes never share an ID. The bridge reads only the `zb1-t<created-ms>-` prefix. An ID starting with `zb1-` must have exactly that shape; any other valid ID is accepted as an older client's. Never regenerate an ID when retrying a write.

#### Who allocates the key

The client does — `key` is required, and an INSERT from the edge names the row it is
creating. Which raises the question the rest of this protocol does not answer: **where does
that value come from when the column is a `serial`/`bigserial`?**

⚠️ **Not from the sequence.** An explicit `id` does not advance `nextval`, so every
edge-written key is a landmine the sequence will eventually step on. The failure is
delayed and asymmetric:

* the **application's** next `INSERT` at that value fails with a duplicate key violation,
  possibly months later, for no reason visible in the app's own history;
* the same collision arriving **through the bridge** does not fail at all — the upsert's
  `ON CONFLICT DO UPDATE` silently overwrites whichever row was there first, and LWW
  decides the winner on a version the two rows never meant to share.

⚠️ **The bridge refuses these writes rather than allowing them.** A mutation for a table
whose primary key is sequence-backed is rejected with `DbAllocatedKey` and no row is
written — the client is told, and nothing is corrupted. Silent cross-row data loss is not
a tuning choice.

⚠️ **The refusal is scoped to the write path, not the table.** Such a table replicates
outbound perfectly well and its readers are not at risk, so it keeps its CDC and its
chains; only mutations are refused. Preflight also reports it at boot, so a table
granted INSERT and shaped this way is named before any client tries.

⚠️ **A refused client is not a blocked client.** A rejected mutation costs you that one
message and nothing else — you keep receiving CDC for the table you were refused on, and
every other table is untouched. There is no per-client penalty anywhere in the bridge: a
verdict is an answer, not a sanction.

⚠️ **This does not close off integer keys** — it closes off *sequence-backed* ones. Drop
the column `DEFAULT` and assign each client a disjoint range and the check no longer fires,
because the sequence is what makes a client-minted value dangerous. In order of preference:

| key | why |
| --- | --- |
| `uuid` (v4/v7) or ULID | the client mints it alone, with no coordination and no collision. **The default choice for an edge-writable table**; v7/ULID also sort by creation time |
| a per-client range or prefix | works with integers, but every client needs an assigned band and the bands must be tracked forever |
| database-allocated | ✅ fine for read-only tables. ⚠️ For edge-writable ones it requires a temp-key-to-real-key mapping and a reply channel to carry it — the bridge has neither today |

#### The key must also be immutable

Client allocation is necessary but not sufficient. A **natural key** — an email address, a
slug, an ISBN — passes the allocation test easily: the client already has the value, so it
can name the row with no coordination at all. It fails a second test that UUIDs pass for
free.

**A primary key that can be edited is not an identity.** Change it and the row's identity
changes with it, and every mechanism here is keyed on identity:

* The change arrives as **one UPDATE carrying `old.<pk>`**, not as a delete plus an
  insert. A client that upserts on the new key gains a row and never loses the old one.
* There is no atomic rename on the wire. The old-key delete and the new-key insert are one
  event that a client must decompose correctly, and a client that reconnects mid-stream may
  see the result of one and not the other.
* **Tombstones are keyed on the primary key** (§7.5), so a tombstone written for the old
  key does not cover the new one.
* ⚠️ **An offline client holds the old key.** It edits a row whose key changed while it was
  away, and its mutation names a key that no longer exists — so the upsert *inserts*,
  resurrecting a row that was renamed away. The tombstone that would normally overrule an
  offline write is on the wrong key to help.

And the conflict semantics differ in kind. Two clients that mint the same UUID have hit a
bug of vanishing probability. Two clients that create `alice@example.com` offline have made
a **legitimate business conflict** — two independent creations of what the schema says is
one entity — and LWW will silently merge them, keeping one user's row and discarding the
other's, exactly as it did for the auto-increment collision above.

So: **primary keys should be immutable and meaningless.** An email belongs under a `UNIQUE`
constraint, with a surrogate `uuid` as the primary key. That is ordinary schema advice
elsewhere; here it is a requirement, because the protocol assumes identity is stable and
gives no way to express that it wasn't.

If an existing `bigserial` table must accept edge writes before it can be migrated, keep
edge keys in a band the sequence cannot reach and set the sequence explicitly:

```sql
SELECT setval('<table>_id_seq', (SELECT max(id) FROM <table> WHERE id < <band_start>));
```

⚠️ **These are the field names.** `primary_key` instead of `key`, or `hlc` instead of
`version`, is refused as `MissingPrimaryKey` / `MissingVersion` — the names are not
sniffed or aliased.

#### When it is refused

Every error below is **permanent**: the same bytes fail identically every time. The client
is told so by a `rejected` verdict (§7.4b), and the operator gets its own record.

⚠️ **A constraint violation is permanent too**, and is refused rather than retried — a
`NOT NULL`, foreign key, unique or check violation is the client's row being wrong, and
five more attempts will not change that. PostgreSQL's SQLSTATE classes `23` (integrity),
`22` (data exception), `42` (privilege / undefined object), `3F` and `0A` are all treated
this way, and the offending code is returned in the verdict's `sqlstate`.

Genuinely transient failures — a lost connection, a server that is not answering, anything
with no SQLSTATE at all — are retried up to `max_deliver` and then reported as `failed`.

| error | cause |
| --- | --- |
| `MissingVersion` | no `version` field, or it is not stringable |
| `MissingPrimaryKey` | no `key` map, or a key column is absent from it |
| `MissingData` | `insert`/`update` with no `data` map |
| `UnknownColumn` | `data` names a column the table does not have, or one the bridge's publication column list leaves out |
| `KeyChange` | a key column in `data` differs from `key`: a key is never reassigned (a rename is a delete and a create) |
| `MalformedSubject` | the subject is not four tokens (§7.1) |
| `ForbiddenTable` | the table is not writable from the edge |
| `NoVersionColumn` | the *table* has no version column configured — outbound-only, not a payload problem |
| `UnknownTable` | the subject names a table the catalogue does not carry |
| `UnknownOperation` | the subject's verb is not `insert` / `update` / `delete` |
| `MissingTable` / `MissingOperation` | the subject has a token missing (a malformed principal usually gets `MalformedSubject` first) |
| `DbAllocatedKey` | the table's primary key is sequence-backed — see "Who allocates the key" |
| `RowTooLargeToReplicate` | the payload is wider than `max_row_bytes` (§3) — storing it would suspend the table for every client |
| `PredatesGcWatermark` | the write's version is at or before the GC watermark (§7.5): its row's tombstone may have been reaped, and applying it could bring a deleted row back. The bridge compares against the current watermark, so this holds even for a client whose own copy of the watermark is old |
| `UnsupportedPayloadType` | a value's MessagePack type cannot be rendered for its column — an array or a map sent to a scalar column |
| `TableIncarnationChanged` | the write's `incarnation` is not the table's: it was dropped and re-created (or restored) since the client made the edit, or dropped with no replacement yet (§7.8). The row of the same key in the new table is not touched |
| `InvalidIncarnation` | `incarnation` is present but not a positive integer. Under admission it is refused at the door: the publish fails with `mutation admission refused: InvalidIncarnation`, and nothing is stored |

⚠️ **A verdict can only have come from the bridge.** A client may publish under its own
`mutation.<principal>.>` and nowhere else — it cannot publish a verdict, to itself or to
anyone else. That is what §7.1's outbox rules rest on: without it a client could fabricate
its own `accepted` and pop an entry for a write that never reached PostgreSQL, or publish
on another principal's reply subject and lie to their client.

⚠️ **The refusal is a missing PubAck, not an exception**, which is why §7.1 requires a
JetStream publish: a core `nc.publish` to a subject you may not write is dropped with no
signal at all. Asserted by `scripts/scenarios/credentials.py` §D.

#### Two failures that look like nothing happening

Both are SQL errors the bridge classifies as **permanent** (`42501 insufficient_privilege`
is class `42`), so each is refused at once and answered with a `rejected` verdict carrying
that SQLSTATE — no retry, no waiting.

The verdict names the SQLSTATE, not the cause; this is how to read one.

**1. The table has not been opened for ingress.** `bridge_writer` is created with *no
table privileges* on purpose — ingress is closed until a DBA opens a table explicitly, so
a new table is never silently writable from the edge. The bridge reports
`permission denied for table <t>`, but the client just sees silence:

```sql
GRANT SELECT, INSERT, UPDATE ON public.<table> TO bridge_writer;  -- + DELETE if the
                                                                  -- table has no
                                                                  -- tombstone column
```

`SELECT` is required as well as `INSERT`/`UPDATE`: the upsert's `WHERE` reads the stored
version to decide the conflict.

**2. An `insert` omits a NOT NULL column that has no DEFAULT.** The INSERT fails, forever, on
every retry. Discoverable from the protocol via `pg.columns[].required` (§3) — `true` marks
exactly this case — so check it before sending rather than after being refused.
`inserted_at`-style columns (NOT NULL, no default, set by the application rather than the
database) are the usual casualty.

⚠️ **This is INSERT-only.** An `update` that omits the column goes through a real
`UPDATE ... SET <only the columns in data> WHERE ...` (§7.4) and does not touch it.

### 7.3 The version value

The client sends the value of the table's version column. For a **new** edit it must
generate one that is greater than the value it holds — in practice "now", rendered
exactly as the CDC payload renders that column, so no format is negotiated and no
precision is lost.

For a timestamp column that rendering is **ISO 8601 with `T` and six fractional digits**,
and the zone suffix follows the column type — both verified against a live echo:

| column type | what CDC emits |
| --- | --- |
| `timestamptz` | `2026-08-18T04:57:10.827000Z` — with `Z` |
| `timestamp` | `2026-08-17T18:10:27.818000` — no suffix |

⚠️ **Migrating the column changes the wire format of every value in it.** A client that
hardcoded one shape keeps working against PostgreSQL, which parses both — so nothing
fails, while that client's own string comparisons quietly stop agreeing with the feed.

⚠️ Neither shape is how PostgreSQL *prints* the column: `psql` shows
`2026-08-18 04:57:10.827+00`, space-separated. A client that matches the database's own
output rather than the wire produces a value the bridge never emits.

* ⚠️ **Microsecond precision or better.** Second precision means frequent ties, and a tie
  is *rejected* by `<`, so a legitimate edit is dropped silently.
* ⚠️ **Ties need a tiebreaker.** Equal versions otherwise let two replicas pick different
  winners and stay divergent. The comparison is `(version, client_id)`.
* ⚠️ **Do not send a future timestamp.** A skewed clock does not write a bad *value*, it
  writes a **sticky** one: nothing compares greater, so the row rejects every later write
  from every client, silently, until wall-clock time passes it.

  The bridge caps it at the database's `now()` plus a tolerance (**5 seconds**,
  `config.Sync.version_future_tolerance`), so the freeze is bounded by that window instead
  of by the size of your clock error. Clamping rather than rejecting, because your *data*
  was never the problem — your clock was.

  When it fires you get a verdict on `mutation_ack.<principal>.<msg_id>` with
  `status: "accepted"`, `reason: "version_clamped"`, and `version` carrying the value
  actually stored, in the wire format above. **Adopt it**: the version you hold is one
  PostgreSQL does not have, and every comparison you make with it will be against a value
  that exists nowhere.

  Tested by `scripts/scenarios/clamp.py`.
* ⚠️ **An integer version is capped at one step.** A counter has the same hole in a
  different coat: a client that writes 2^62 wins once and nothing is ever greater,
  so the row is frozen for everyone. The bridge compares with the value you sent —
  the write wins if it is newer — but STORES at most one step: a fresh row at most
  `1`, an update or a delete at most `stored + 1`. When the two differ the verdict
  says so, `reason: "version_clamped"` with `version` carrying the value stored;
  adopt it, and send `stored + 1` on your next write as a counter is meant to be
  advanced. A delete on such a table stamps the tombstone with the database's
  `now()`, since a counter is not an instant the sweeper can age. Tested by
  `scripts/scenarios/intclamp.py`.

#### The column's *type* decides whether last-write-wins is sound

There are only a few type facts a client author has to know, and they all live here.
Everything else about types is in §4 "Value encoding"; these are the ones that decide
whether an edit survives.

The bridge reports each of these at startup, and again when a table appears while it is
running — but the log is the operator's, and the consequence is the client's, so:

| the version column is | what happens | what the client must do |
| --- | --- | --- |
| `timestamptz` | ordering is sound — the value is UTC, and `Z` says so | nothing; send it back as received |
| `timestamp` (no zone) | ⚠️ **a naive wall-clock reading.** LWW compares two clients' strings, so the moment one stores local time and another UTC, the *wrong* write wins — and nothing errors | send UTC, always, whatever the local zone. Never `new Date(v)` on a value with no `Z` (§4) |
| `timestamp(0)` / second precision | ⚠️ concurrent edits inside one second **tie**, and a tie is rejected by `<` | nothing to do client-side; the column needs `(6)`. Ask the DBA |
| nullable | ⚠️ a NULL stored version makes `stored < incoming` evaluate to NULL, which rejects the write | nothing client-side; the bridge keeps an `IS NULL OR` guard, but `NOT NULL` removes the question |
| `bigint` / `int` | sound, and immune to clock skew — but **nothing maintains it for you** (see below) | treat it as opaque and monotonic — increment, never derive from a clock |
| `created_at` / `inserted_at` | **refused.** Set once at insert, so as a version it rejects every update forever | pick a column that changes on write |

⚠️ Ecto's `timestamps()` and Rails' `t.timestamps` both produce `timestamp without time
zone`. The `zebridge_timestamp_guard_t` event trigger refuses a new naive column, so this
concerns tables that predate it, or where it is disabled: check before you enable one.

⚠️ **Asking for UTC in Ecto does not get you a UTC column.** `timestamps(type:
:utc_datetime_usec)` maps to plain `timestamp` — measured, not assumed. The `utc_` is a
promise Ecto keeps *in Elixir*, coercing on the way in and out; the database stores digits
with no zone attached. That promise does not extend to this protocol, because the bridge
applies edge writes with raw SQL and never passes through Ecto. A client sending local
time is accepted, compared against other clients' UTC values, and silently wins or loses
on the offset.

`timestamps(type: :timestamptz)` removes the whole question for the same eight bytes and
the same precision, and Ecto still reads it back as a `DateTime`. For a table that accepts
edge writes it is worth the migration.

#### Making the version true for writers that are not the bridge

⚠️ **The bridge stamps the version on every write it applies, and the bridge is not the
only writer.** A cron job, a `psql` session, another service, or an ORM path that forgets
can change a row without touching its version. The stored value then no longer describes
the row, and a client's **older** edit beats a **newer** server write — silently, and
correctly by the rule.

Two triggers close it, installed per table by the DBA. They change no shape and break no
query, which is what makes them usable on a database you do not control:

```sql
SELECT zebridge_install_write_guards('public.users', 'updated_at', 'deleted_at');
--                                                    ^version      ^tombstone (optional)
```

| trigger | what it does |
| --- | --- |
| `BEFORE UPDATE` | stamps the version **only if the statement did not set it** — so the bridge's own value, and a well-behaved ORM's, are left alone |
| `BEFORE DELETE` | writes the tombstone and suppresses the physical delete, so §7.5's resurrection guard applies to *every* writer |

⚠️ **Once the delete guard is on, only the sweeper can physically delete from that table.**
An admin running `DELETE FROM t WHERE …` gets a tombstone. That is the intent, and it is
also a real surprise during a cleanup. The sweeper is recognised by `zb.principal`, the
same setting the RLS policies read — so:

```sql
SELECT set_config('zb.principal', 'zb_sweeper', false);  -- this session only
SELECT zebridge_remove_write_guards('public.users');     -- permanently
```

⚠️ **The column names must match that table's catalogue row (`version_col`,
`tombstone_col`).** `zebridge_enable(...)` writes the row and installs the guards in one
transaction, so they cannot drift; a direct `zebridge_install_write_guards` call naming a
different column makes the bridge and the database disagree about what "version" means,
with no error anywhere. `zebridge_audit_write_guards()` lists what is actually attached so
the two can be compared. Tested by `scripts/scenarios/guards.py`.

#### Why the sound type is not the default

An integer version is better arithmetic — no clock, no skew, no precision question, no
ties from a coarse timer. It loses on something else entirely: **who keeps it current.**

`updated_at` is maintained by the framework on every write, for free and everywhere —
that is what `timestamps()` and `t.timestamps` *are*. An integer version is maintained by
nobody unless you arrange it, and every write path that forgets leaves the column stale.
A stale version is not a visible error: the row simply stops being updatable from the
edge, or the next edge write wins against a newer database write. LWW keeps comparing;
it just compares the wrong thing.

The frameworks do offer an integer counter, and it is worth knowing why it does not
simply drop in:

* **Ecto** `Ecto.Changeset.optimistic_lock(:lock_version)` and **Rails**
  `lock_version` both increment an integer automatically on update.
* But they are **opt-in per changeset**, not global like `timestamps()` — one update path
  built without it silently stops maintaining the column.
* And their conflict policy is the **opposite** of this protocol's: a version mismatch
  *raises* (`Ecto.StaleEntryError`) rather than letting the later write win. Pointing the
  bridge at that column puts two policies on one value — the application rejecting
  conflicts, the edge resolving them — and the bridge's upsert increments it from SQL
  without the ORM's knowledge.

So: `bigint` is the right choice when you own every writer and can guarantee the
increment. Otherwise a `timestamptz` the framework already maintains is worth more than
the better type, and the ⚠️ rows above are the price of that.

### 7.4 Making a table writable from the edge

Everything a table needs before it can accept writes, in one place. Reading is unaffected —
a table failing any of these still replicates outward normally.

**1. A primary key that the client can mint and will never edit.**

```sql
CREATE TABLE public.notes (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),  -- see note on the default
  body        text NOT NULL,
  deleted_at  timestamptz,                    -- tombstone (item 3)
  inserted_at timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()   -- version (item 2)
);
-- one call: catalogue row, grant (item 4), guards, publication — atomically
SELECT * FROM zebridge_enable('public.notes'::regclass,
    public_reason => '…', writable => true,
    version_col => 'updated_at', tombstone_col => 'deleted_at',
    tiebreak_col => 'last_writer',
    publication => 'my_pub',  -- named, never defaulted: it decides which feed carries the table
    dry_run => false);
```

⚠️ `timestamptz` for the version column, not `timestamp` — it sidesteps every caveat in
§7.3. `NOT NULL DEFAULT now()` on both timestamps means a client that omits them still
inserts successfully (item 5).

**Keep the `DEFAULT` on the key**, even though the client always supplies it. It is not a
fallback for a forgetful client — a mutation missing `key` is rejected as
`MissingPrimaryKey` before any SQL runs, so the default cannot fire on the edge path. It is
there so the *application's own* server-side inserts keep working unchanged. Unlike a
sequence, `gen_random_uuid()` holds no state, so nothing falls out of step when the client
allocates instead (§7.2).

* Type `uuid`. **v7 is preferred over v4**: both are collision-safe, but v7 embeds a
  timestamp, so keys sort by creation time and index inserts stay append-only instead of
  scattering across the B-tree. PostgreSQL 18 has `uuidv7()`; before that, mint it client
  side — which the client is doing anyway.
* **The name does not matter.** The bridge reads the key from the catalog
  (`pg_index.indisprimary`), so it can be called anything.
* Never `serial`/`bigserial` (§7.2), never a natural key such as an email (§7.2).
* **Single column.** Composite keys are supported everywhere — local DDL, the upsert's
  conflict target, and delete-by-key — and are the right
  choice for read-only tables. For *writable* ones, prefer a surrogate; see below.

#### The catalogue names your columns; the wire names never change

One recurring confusion, worth stating once: the catalogue (`zebridge_catalogue`) maps
protocol concepts onto *your* schema. Every column name in it is yours to choose. Every
payload field name is fixed by this protocol.

```txt
version_col   = 'updated_at'    -- version   — your column names
tombstone_col = 'deleted_at'    -- tombstone
tiebreak_col  = 'last_writer'   -- tiebreak
```

| protocol concept | payload field | column | who writes it |
| --- | --- | --- | --- |
| version | `version` | `version_col` (default `updated_at`) | the bridge, from the field |
| tombstone | *(none)* | `tombstone_col`, optional | the bridge, on a delete |
| tiebreak | `client_id` | `tiebreak_col`, optional | the bridge, from the field |
| primary key | `key` | from the catalog | the client, in `data` |

⚠️ The bridge stamps the version and tiebreak columns **from the envelope**, and ignores them in `data`. A client that sets `last_writer` directly is not honoured — otherwise it could claim any identity when a tie is broken, which is the same forgery the version column is protected from.

**2. A version column that changes on every write.** `updated_at` by default; set per table in the catalogue (`version_col`). Its *type* decides whether LWW is sound — see §7.3, and note the common case (`timestamp without time zone`) is the one with caveats.

**2b. A tiebreak column, if equal versions are possible.** ✅ `tiebreak_col` in the catalogue.
Without one, two writes carrying the *same* version are both **refused** — which is not a resolution: two replicas each holding the other's row refuse each other forever, silently.
With one, the higher `client_id` wins, and the winner's id is stored so the comparison is `(version, client_id)` as §7.3 describes.

**2c. Register columns, for a document several clients edit.** Optional: `register_cols` in `zebridge_enable`. A `jsonb` column of registers `{v, t, w}` (COOPERATIVE_EDITING.md) is merged by PostgreSQL on every accepted UPDATE: the trigger `zebridge_merge_registers_t` (`BEFORE INSERT OR UPDATE OF <cols>`) runs `zebridge_merge_register_cols`, which calls the merge function `zebridge_merge_registers` and refuses a value that is not a JSON object or `NULL` (SQLSTATE 22023): per key the later `t` wins, then `w`, and keys on one side only are kept. The version still decides whether a write is accepted; the merge decides what an accepted write changes inside the column. Without it, an accepted write replaces the whole document, including registers its writer never saw. It is declared on each call: `zebridge_enable` without it drops the trigger.

⚠️ Ties are the **normal** case for an integer version column — two clients that read the same value both send `stored + 1` — and happen with timestamps whenever two writes land in the same microsecond. A `timestamptz(6)` table with one writer may never need this; a counter-versioned table needs it immediately.

Verified order-independent: the higher id wins whether it arrives first or second, which is the property that makes replicas converge rather than race.

**3. A tombstone column, if deletes must survive offline clients.** Without one a delete is physical, and an offline client's queued edit **resurrects the row** — there is no "row not found" on this path (see below). With one, the delete is a soft delete that LWW can overrule. Configured as that table's `tombstone_col` in the catalogue (§7.5).

**4. A grant.** `bridge_writer` starts with no table privileges, deliberately:

```sql
GRANT SELECT, INSERT, UPDATE ON public.<table> TO bridge_writer;   -- + DELETE if no
                                                                   -- tombstone column
```

**5. Every `NOT NULL` column either has a `DEFAULT` or is sent in `data`.**
`pg.columns[].required` (§3) marks exactly the columns that must be sent, so a client can
check a payload before it leaves rather than after it is refused (§7.2).

#### Composite keys: the arity is not the problem

A composite key fails for the same reason a single natural key does, when it fails at all.
`(phone, email)` is unusable because both columns are **editable**, not because there are
two of them — it would fail identically as one column. Meanwhile a link table keyed
`(user_id, role_id)` passes every test above: both columns are foreign keys to UUIDs the
client already holds, both are immutable, and changing one does not edit the relationship,
it names a *different* one.

So the rule is unchanged — immutable and meaningless, per column. But for an edge-writable
table there is a second, subtler reason to prefer a surrogate anyway:

⚠️ **Re-creating a soft-deleted row reuses its tombstone.** The upsert sets only the
columns present in `data`, so a row that was tombstoned and is then re-inserted under the
same key keeps its `deleted_at` — it comes back *still deleted*. That is easy to hit on
exactly the tables composite keys suit: remove a role, re-add the same role, and the
relationship is recreated on top of its own deletion. A client can work around it by
sending `deleted_at: null` explicitly, but it has to know to.

With a surrogate `uuid`, re-adding is a new row with no history to fight, and
`(user_id, role_id)` becomes a `UNIQUE` constraint. Natural uniqueness is a constraint;
identity is a key. The same split as email, one level up.

#### `update` answers "row not found"

`insert` and `update` are different statements server-side. `insert` is an upsert on the
primary key — what makes a retried client-minted key idempotent rather than a
duplicate-key error. `update` is a real `UPDATE ... SET <the columns in data> WHERE <pk>
AND <version guard>` — no `ON CONFLICT`, no INSERT branch, so a key that does not exist
(or whose row was tombstoned, §7.5) affects zero rows rather than inventing one. Zero
rows runs through the same classify step `delete` uses: the bridge follows up with a
cheap `SELECT` on the key to tell "gone" from "stale", and the mutation gets a
definitive verdict either way — `row_deleted` when the row does not exist or is
tombstoned, `stale` when it exists and the version guard rejected a write that arrived
too late (§7.4b). **A client handles `row_deleted` on an `update` reply the same way as
on a `delete` reply** — pop, and surface it: the row is gone, not merely unconfirmed.

The consequence for a wrong or stale key, by operation:

| operation | key does not exist | key exists, version guard rejects |
| --- | --- | --- |
| `insert` | creates the row (that is the point) | `stale` — someone else already wrote a newer version |
| `update` | `row_deleted` — nothing to update | `stale` |
| `delete` | `row_deleted` | `stale` |

`update` and `delete` behave the same way here, which is the safer default for
both: neither invents a key, so a wrong or late key is rejected rather than silently taken as
license to create or overwrite. Item 3 (a tombstone column) still matters for a different
reason — without one a *soft* delete's WHERE clause has nothing to detect once the physical
row is gone, so an offline edit to a hard-deleted row can still land on a key GC has already
reclaimed if it lands inside that window; the tombstone is what makes `deleted_at IS NOT
NULL` a stable, queryable fact for the classify step to find instead of a row that simply no
longer exists.

### 7.4b The reply channel — `mutation_ack.<principal>.<msg_id>` ✅

Every delivery the bridge reaches a conclusion about gets a verdict on the subject below. A retry replays the recorded outcome, using the principal that wrote it and the original message ID the client chose:

```
mutation_ack.<principal>.<msg_id>
```

⚠️ **The `msg_id` becomes a subject token**, so it must not contain `.`, `*`, `>` or
whitespace — a dot silently adds a token and the reply lands somewhere the client is not
listening. Use a UUID or a hex string.

⚠️ **Deliberately outside `mutation.>`.** The ingress consumer filters on that prefix, so a
reply published under it would be read back by the bridge as if it were a write.

**Payload**:

```json
{
  "status":   "accepted" | "stale" | "row_deleted" | "rejected" | "failed" | "indeterminate",
  "reason":   "",
  "sqlstate": "",
  "detail":   "",
  "seq":      186,
  "version":  "2026-08-19T05:55:40.495972Z"
}
```

| field | meaning |
| --- | --- |
| `status` | what to do with the outbox entry — the table in §7.1 |
| `reason` | machine-readable qualifier; `version_clamped` on an accepted write whose version was capped (§7.3), `rate_limited` on a `failed` write refused by the ingress rate limit past the delivery limit, the error name otherwise |
| — | a publish itself may be refused by the MUTATIONS stream (`maximum messages per subject exceeded`): the principal has that many writes queued. Not a verdict — the `PubAck` is the error. Both clients keep the entry and try again after their grace |
| `retry_after_ms` | only with `rate_limited`: how long to hold the outbox before sending again. Both clients honour it. Rare: a write refused by the rate limit is normally NAK'd with a delay and redelivered by JetStream when its turn comes, so the client sees a slower `accepted` and nothing else; this verdict comes only after the delivery limit (fifteen refusals) |
| `sqlstate` | PostgreSQL's code when it refused; empty on success |
| `detail` | **first line only** of the server's message. Its `DETAIL` can quote rows written by other tenants, so the rest is kept to the operator's log |
| `seq` | the `MUTATIONS` stream sequence — the number the client already got in its `PubAck`, so it can correlate without having stored its own `msg_id`. **Absent** when the verdict is delivered from its receipt by a park credit: an ordered write that waited for its predecessor and was released, or one whose verdict was lost to a crash after its commit. Key on the subject's `msg_id`, which every verdict has |
| `version` | the version **actually stored**, in the wire format of §7.3. Authoritative: after a clamp it is not what you sent |

**The six statuses**:

| status | it means | client |
| --- | --- | --- |
| `accepted` | rows changed | pop |
| `stale` | zero rows; the row is present and undeleted, and a newer version won | pop, do **not** hand-revert — the winning row arrives via CDC |
| `row_deleted` | zero rows; the row is gone or tombstoned | pop, and surface it |
| `rejected` | PostgreSQL refused, and will refuse the same bytes again — constraint, privilege, bad type | pop; retrying cannot help |
| `failed` | the attempt failed for a reason that may not recur, after the delivery limit | keep, or resend under the same `msg_id` |
| `indeterminate` | this attempt did not run, and whether an earlier attempt committed is unknown: `MessageIdExpired` (the ID is older than the receipt minimum and has no receipt), `MessageIdReused` (the ID already names a different write), `ReceiptUnreadable` | pop, never resend under a new ID, and reconcile (§7.4c) |

Newly adjudicated writes commit their SQL effects and definitive outcomes together before acknowledgement on `MUTATIONS`; permanent SQL refusals commit their rejection receipts. A duplicate is acknowledged after reading its existing receipt, **and only once that receipt is replicated**: it can be visible and not yet on the synchronous standby (the wait of its COMMIT was cancelled, or PostgreSQL restarted), so the bridge commits a small WAL record first, whose own wait covers it. A COMMIT that answers success with PostgreSQL's warning that it stopped waiting is treated as ambiguous: no verdict, and the retry goes through that same path. Without a synchronous standby neither waits for anything but the local disk. If the bridge stops between commit and acknowledgement, JetStream delivers the write again and the receipt supplies the original semantic outcome, including the stored version. Delivery fields such as `seq` are rebuilt for the current message. ID-policy refusals (expired, reused, future or invalid) execute no mutation SQL and create no new receipt. Temporary database or receipt failures are retried; exhausting the delivery budget returns `failed` without storing a definitive receipt. An ambiguous commit is never classified as a permanent rejection.

**Durable receipts.** Receipts live in the bridge-owned `zebridge_private` schema, outside public replication, reader grants and client write routes. The key is the principal and original message ID, with the ID's derived UTC month as the partition key. On admission-queue messages the original ID must come from `ZB-Client-Msg-Id`; direct mode uses `Nats-Msg-Id`. A SHA-256 fingerprint covers a length-framed route and the payload's exact received bytes. A matching retry gets the recorded outcome before current table metadata, grants or GC watermark checks; the same ID with different content gets `indeterminate` with `MessageIdReused`.

The listener takes transaction-scoped advisory locks in one global order, then reads receipts in a fresh Read Committed statement. It runs only undecided writes and inserts completed receipts in the same transaction. The exact text key remains protected by a unique constraint; a collision of advisory lock hashes only serializes unrelated work. One database completion guard per transaction records the undecided identities and fingerprints, verifies the completed multiset, and refuses an early COMMIT that skipped recording receipts or closing the guard. Receipt locks do not prevent deadlocks involving application rows or triggers, so retry handling remains necessary. Only transactional effects are covered; external side effects or PostgreSQL sequence consumption do not become transactional.

New IDs carry their creation time once, and outbox retries preserve the ID and bytes. The default retry horizon is 180 days, also bounding how long a device can remain offline with pending writes. Maintenance monotonically raises the minimum accepted creation time and creates partitions through next month; it never prunes automatically. Administrator pruning can drop whole expired monthly partitions, while the legacy sentinel partition is never pruned. A retained receipt still answers an old ID; an older ID without one returns `indeterminate` with `MessageIdExpired` and never executes. Future or malformed IDs without a receipt are refused. Normal builds and fresh installs enable the completion guard; an existing disabled policy requires explicit administrator enablement after draining old workers. See [Operations](OPERATIONS.md#upgrading-mutation-receipts).

**What the libraries report.** Both client libraries turn these statuses into one outcome per write, reported once when final (`onVerdict` in zb-client-ts, the poll report's `outcomes` in libzb): `applied` (`accepted`); `rebased` (`stale`, and the library re-sent the edit because the winner changed other columns: `rebasedAs`); `lost` (`stale` on the same columns: `lostColumns`); `deleted` (`row_deleted`); `rejected`, with `reason`, and PostgreSQL's `sqlstate` and `detail` when it refused; `indeterminate` (`indeterminate`, or a status the library does not know), with `reason`, then `reconciled` once its reconciliation finished (§7.4c). A `failed` or `rate_limited` write has no outcome yet: it stays in the outbox.

⚠️ **`accepted`, `stale` and `row_deleted` are all successes at the SQL level**, and two of
them are *zero rows affected*. The bridge tells them apart by reading the row's state in
the same transaction as the write; a client cannot derive them and must not try.

**Collecting a verdict you were not there for.** The reply is retained in `VERDICTS`,
so a client that reconnects asks for it by key — `$JS.API.DIRECT.GET.VERDICTS.
mutation_ack.<principal>.<msg_id>` (the same exact-key direct-get form as `$KV.tenants`)
— for every entry still in its outbox, and settles each answer through the same handler
as a live verdict; a 404 means not judged yet, or judged longer ago than the stream keeps,
and the entry is replayed. The grant is `DIRECT.GET.VERDICTS.mutation_ack.<principal>.>`,
scoped to the principal's own replies. ⚠️ Not a JetStream consumer on `VERDICTS`: a
consumer's `MSG.NEXT` cannot be scoped below the stream, so one principal could pull
another's verdicts by guessing a consumer name.

⚠️ **This is one reply per mutation**, so a write-heavy deployment carries roughly twice
the ingress message count. That is the price of §7.1's "pop only on a definitive reply" —
without it a correct client cannot distinguish an applied write from one lost in transit,
and retries forever, idempotently and silently.

Tested by `scripts/scenarios/replies.py` (all three success outcomes) and
`scripts/scenarios/clamp.py` (the `version` field and `version_clamped`).

### 7.4c Reconciling an `indeterminate` write

`indeterminate` settles a write for retransmission but not for its outcome: an earlier attempt may have committed, or none did. Only the authoritative state can say which, so both client libraries reconcile.

Clients that predate this section do not provide the guarantee below; see [OPERATIONS](OPERATIONS.md#client-requirements-for-indeterminate-recovery).

1. **Settle durably.** In one local transaction the outbox entry is removed and a reconciliation marker is stored. A crash leaves one or the other: the queued write, which is resent and answered again, or the marker, which is reconciled at the next pass. The optimistic row stays as it is for now. The library never resends the write under a new ID: re-enqueuing it is the application's decision.
2. **Rewind.** The write's table loses its generations watermark, so its next seed is a full that replaces its optimistic row, and the write's CDC route returns to position 0. A route under reconciliation is not tailed. The TS client stops buffered tail work and waits for active flushes and idle checks before persisting the rewind; consumer setup cannot race that transition. Several markers on one route share one rewind.
3. **Heal from the hub.** The gap path reseeds every table on the route, from the hub's chain only, never a seeding leaf, which may be behind the commit in question. The tail resumes at the chain's cut, so every commit after the cut arrives too. Rewinding the route, rather than waiting for a chain newer than the replica's position, cannot starve under continuing load.
4. **Clear.** After the seed lands, the library captures every required route's stream end and persists those targets with the healed state. The marker is removed, and `reconciled` reported, only when the tail reaches every target. An unavailable stream, timeout or permission error keeps the marker unresolved; it cannot be treated as an empty stream. Until then the write stays visibly unresolved: `reconciling` in libzb's poll report, `reconciling()` in zb-client-ts. A lost connection or a restart leaves the marker for the next pass.

Target-read failures are isolated per marker: healthy routes can finish while another route is unavailable. On-demand and unfollowed tables have no automatic authoritative seed/tail path. Their markers remain unresolved, including across restarts, and no `reconciled` outcome is emitted. In TS, parked markers remain counted by `reconciling()` but do not keep the retry timer running. Reopening the replica with the table configured as followed lets the normal hub recovery complete. Merely ingesting an on-demand answer does not clear the marker: the library has no proof that an arbitrary answer covers the uncertain write.

After any full seed, the writes still in the outbox are applied again over the seeded rows, oldest first, each with a fresh before-image: a full replaces the rows and would otherwise drop their optimistic copies. This applies to every full, not only to reconciliation.

Tested by `scripts/scenarios/reconcile.py`, for both libraries: a write that never committed, one that committed while its client was away, a pending write kept through the reseed, the GC gate below, persisted pending/rewound/healed states after a reopen, and on-demand markers retained until the table is followed. Focused TS tests cover target-request failure and buffered/in-flight tail work during a rewind; libzb unit tests cover all-or-nothing target capture.

### 7.5 Deletes, tombstones, and the GC watermark

A delete from the edge is a **soft delete**: the row survives with its tombstone column
set, so that an offline client's later edit can be overruled instead of resurrecting the
row. Tombstones are reaped after `GC_THRESHOLD_MS`, which is therefore **the maximum
offline window with pending writes that this deployment supports**.

⚠️ **A parent cannot be tombstoned while a live child references it.** A tombstone is a delete on every replica, and a replica's foreign keys have no cascade, so PostgreSQL refuses the tombstone at the source (a trigger on the tombstone column, `foreign_key_violation`) and the writer receives `rejected` naming the child table. Delete the children first. The converse contradiction, a foreign key `ON DELETE CASCADE` into a table that keeps tombstones, is refused by `zebridge_enable` and by the DDL guard: the cascade's physical deletes would never reach a replica. The sweeper reaps children before parents.

⚠️ **A client removes the row the moment the tombstone arrives.** The soft delete reaches
a replica as an ordinary `update` whose tombstone column is set — on CDC, in a delta
row, or as the client's own optimistic apply — and the physical reap that follows is
never forwarded (§4). So the tombstone *is* the delete on the client side: a replica that
keeps tombstoned rows holds them forever. The reference clients apply one rule at all
three doors: tombstone present and not null → delete by key.

A **base** carries live rows only: a client applies it as a wipe and a reload in one transaction, so a row absent from it is gone on the replica whether or not the base named it. A **checkpoint** and a **delta** keep their tombstoned rows — that is the delete signal for a client catching up through the chain (§6) — and the object built at the tick the tombstone was set carries it for as long as the chain keeps that generation, whatever the sweeper reaps later. This is the whole reason `GC_THRESHOLD_MS` must outlive what the chain promises: past it, a delete exists only as an absence, and only a base states absence. On a table with the soft-delete guard (`zebridge_soft_delete_t`) the only physical deletes are the sweeper's reaps, and the producer forces no base for them; a table without the guard still gets a base whenever its delete counter moves, since nothing else can carry an absence.

> ### 🔴 **DBA — a table is created for this**
>
> **`public.zebridge_gc_watermark`** is created by `init.{core,write}.template.sql`, added to the
> publication there, and written by the tombstone sweeper (`zig-out/bin/bridge_sweeper`).
> It is not an application table and no migration creates it.
>
> | | |
> | --- | --- |
> | **created by** | `init.{core,write}.template.sql`, at bootstrap — before any migration runs |
> | **written by** | `bridge_sweeper`, once per pass, as principal `zb_sweeper` |
> | **read by** | every client, through CDC |
> | **grants** | `SELECT` to the reader, `SELECT/INSERT/UPDATE` to the writer, no `DELETE` |
> | **rows** | exactly one, `id = 1`, CHECKed; `watermark` only moves forward (trigger) |
>
> ⚠️ **Do not drop it, and do not remove it from the publication.** The row reaches clients
> through CDC and nothing else, so an unpublished watermark is one nobody can read — and
> §7.1 tells clients to consult it before flushing an outbox. Dropping it does not fail the
> bridge; it silently removes a guarantee.
>
> ⚠️ **If no sweeper runs, nothing is reaped and the watermark never moves.** That is
> correct rather than broken, but it means this table records what the sweeper last did,
> not that it is running. `SELECT * FROM zebridge_audit_sweeper();` lists tenants whose
> tombstones will never be reaped because the sweeper is not mapped to them.

#### The floor: one per database, and it never goes down

The watermark is a fact about the database's history — "a write older than this can no longer be replayed safely" — not a setting of whichever bridge or sweeper wrote it last. Once a tombstone is reaped nothing can un-reap it, so:

- **One policy, one owner.** One sweeper per database, enforced by a session-level advisory lock on its working connection; bridges never write the row ([OPERATIONS → Sweeper](OPERATIONS.md#sweeper)).
- **Monotone, in the database.** A trigger refuses an `UPDATE` that lowers `watermark`, a `DELETE` and a `TRUNCATE`, whoever issues them; re-applying the init SQL leaves the row alone. A longer retention leaves the floor where it is. An operator restoring a backup taken before the reaping steps around the trigger by name (`ALTER TABLE … DISABLE TRIGGER zebridge_gc_watermark_monotone`), knowing what that asserts.
- **Advance, then reap.** A pass moves the floor first and reaps strictly before the boundary that call returned, so there is never a committed state with a reaped tombstone and an older floor. The advance waits (bounded) for the writes in flight.
- **Every write is checked against the same floor, inside its own transaction.** The bridge reads the floor under a shared advisory lock in the transaction that holds the write (`zebridge_gc_floor_acquire`); the sweeper's advance takes it exclusively. A write that passed the old floor therefore commits before any tombstone behind the new one is reaped, and a write that starts after reads the new floor — whichever bridge received it. A floor that cannot be read fails the attempt (retried); it is never silently off.
- **Readers of history use the floor, not the configured retention.** The producer owes a full instead of a checkpoint when the window opens before the floor.

#### Where the watermark is: `zebridge_gc_watermark`

✅ A **replicated table with one row**, arriving through CDC like any other. A client reads
it from its own replica — no extra subscription, no request, and it is already there after
an offline period rather than needing a fetch at the moment it matters most.

```
cdc.zebridge_gc_watermark.update
{"id":1,
 "watermark":    "2026-08-18T19:30:04.706571Z",   ← nothing soft-deleted before this survives
 "threshold_ms": 1800000,                          ← what the sweeper is configured with
 "swept_at":     "2026-08-18T20:00:04.706571Z",   ← when it last ran
 "reaped":       0}                                ← rows removed in that pass
```

Before flushing an outbox that has been sitting, compare the oldest queued `version`
against it:

```txt
oldest queued version < watermark  →  that write cannot be judged safely
```

What to do then is a product decision — discard, ask the user, or send with an explicit
intent to resurrect — but the client must not send it blindly.

Both client libraries apply this gate only to a write they never published. Each outbox entry records, before its first send, that it was published. A write never published cannot have committed, so reverting it locally is exact, and the library reports it `rejected` with reason `PredatesGcWatermark`. A published write is sent again: the bridge reads its receipt first and returns the recorded verdict if it committed, and refuses it with `PredatesGcWatermark` against the current watermark if no attempt did.

⚠️ **Check `swept_at`, not just `watermark`.** A stopped sweeper leaves a watermark that
looks perfectly valid and is frozen: `swept_at` far in the past means the line has not
moved, and tombstones older than it may *also* be gone if the sweeper ran, died, and left
no trace. Treat a stale `swept_at` as "cannot judge" rather than as "nothing was reaped".

⚠️ It is written **after** the deletes, never before — the guarantee is "nothing older than
this survives", so publishing first would advertise a line the sweep had not yet reached
and a client trusting it would discard writes that were still safe.

⚠️ **A deployment with no sweeper running never reaps anything**, so the watermark stays
where it was and every queued write looks safe. That is correct — nothing was deleted — but
it means the table is not evidence the sweeper works, only evidence of what it last did.

---

### 7.6 Rebase on stale

`stale` judges a version, not a column: the write's stamp is below the row's. The
client holds the sparse `data` it sent, the before-image it stored with the outbox
row, and — before or after the verdict — the winning row, which arrives over CDC
with a version above the refused stamp. From those three it decides once the winner
is here:

- a column of the edit was changed by the winner when the local row holds neither
  the pre-write value nor the edit's own value (the CDC row overwrote the optimistic
  copy with something else);
- none changed: resubmit the same `data` as a new UPDATE with a fresh HLC stamp. The
  floor puts it above the winner, so it is accepted and echoes like any write;
- any changed: drop, and surface the loss naming the column. Last-writer-wins stands
  on the contested column.

Only an UPDATE qualifies. An edit made while the row was not here (no before-image)
counts every column as the winner's and is dropped. The resubmission is a normal
write in every respect: outbox row, optimistic apply, watermark gate, verdict.

### 7.7 Key columns are immutable

A write addresses its row by `key`, and an INSERT stores the row under it: a key column
present in `data` must carry the key's own value, for an INSERT as for an UPDATE. A
different value is refused by the ingress as `rejected` / `KeyChange`, and both client
libraries refuse it before an outbox row exists. A rename is a DELETE of the old key and an INSERT under the new one, and the
old key's tombstone keeps it occupied until the sweeper reaps it (§7.5).

### 7.8 A write belongs to its table incarnation

A table dropped and re-created under its name is another table, even with the same shape and the same keys. An edit of row 42 made against the old table must not change row 42 of the new one, whose version may be older than the edit (a restore), so last-write-wins cannot be relied on to stop it. When the descriptor carries `incarnation` (§3), every write says which incarnation it was made against, and the bridge enforces it.

**What the bridge does.**

- **Receipts first.** A write with an existing receipt is answered from it, whatever happened to the table since; it is never judged again.
- **The check.** Otherwise it checks the write's `incarnation` in the write's own transaction, under a lock a `DROP TABLE` must wait for, so the table cannot be replaced between the check and the commit.
- **Outcomes.** Another number, a table dropped with no replacement, or a table replaced without the change being recorded (a restore with the event triggers off) is `rejected` / `TableIncarnationChanged`, durably. A failure to read or lock the incarnation is retried, never a rejection.
- **Batches.** In a batch each write gets its own outcome.

**What a client does.**

- **The stamp.** It is the incarnation of the rows the user can edit: recorded when a seed or fence commits the table's anchor, from the chain's manifest, per anchor scope. A table that was re-created keeps its old stamp until its rows are replaced, because until then the visible rows are the old incarnation's. A table whose rows arrive as query answers takes the descriptor's `incarnation`. A replica seeded before stamps existed takes the descriptor's when its anchor's seed epoch is the descriptor's.
- **New edits are refused** before the local row changes and before anything is queued:
  - `TableNotWritable`: the descriptor says `writable: false`;
  - `IncarnationUnknown`: the descriptor says `incarnation: null`, or the client cannot state the stamp of the rows it shows;
  - `ReplacementIncomplete`: the table's rows are being replaced (a seed or fence is owed).
- **Queued stamped writes are never refused.** A write already queued keeps its message ID and its stamp across restarts and is sent and settled whatever the descriptor says later.
- **Drops.** When a table is dropped, emptied or re-keyed, its stamped writes stay for the bridge to settle (a write another table's `after` names must get a durable verdict). Unstamped ones are discarded, as before stamps.
- **Other incarnations.** Once the client's stamp for the table moves on, its older stamped writes belong to another table. They are never replayed over the new rows, never reverted or rebased locally, and their verdict is reported once with nothing changed locally.

**Writes without a stamp.** A write with no `incarnation`, from a client older than stamps or from a table the bridge does not ask stamps for, is checked as before: by its version against the row. Its original target cannot be reconstructed from the current manifest, so it cannot be held to an incarnation.

The switch that makes descriptors carry `incarnation`, and the order of a rollout, are in OPERATIONS ([Turning on incarnation stamps](OPERATIONS.md#turning-on-incarnation-stamps)).

## 8. Ordering guarantees

What the bridge promises:

1. **WAL order is preserved** into NATS. PostgreSQL serialises DDL against DML via
   ACCESS EXCLUSIVE locks, so an "old-shape row after a schema change" cannot exist —
   verified.
2. **Schema before dependent row.** When a schema event and CDC events land in the
   same flush, the schema is published first.
3. **Per-subject order.** Events on the same subject reach the stream in WAL order.
4. **At-least-once with dedup.** `Nats-Msg-Id` lets JetStream reject duplicates.

What it does **not** promise:

1. **Cross-subscription order at the client** — KV and CDC are independent (§5).
2. **Cross-table transactional atomicity.** Batching is time- and size-based, not
   transaction-based, so two tables changed in one PostgreSQL transaction may arrive
   in separate messages.
3. **Exactly-once application.** Dedup covers retries; the client must be idempotent
   (upsert on PK, delete by PK). ⚠️ Delivery is **at-least-once**, so a client that
   applies an INSERT as a plain `INSERT` will duplicate rows on any redelivery — a
   reconnect at the wrong moment is enough. Duplicates on the client are not repairable
   from the feed: nothing later says "that row was a copy".

---

## 8b. What the bridge creates in your database

🔴 **DBA reference.** Everything here is created by `init.{core,write}.template.sql` at bootstrap —
before any migration runs — and is owned by the bridge rather than by your application.
The reverse links live in that file: every object carries a `-- <what it is> — see <doc>`
line above it, so the two directions answer each other.

| object | kind | what it is | why it matters |
| --- | --- | --- | --- |
| `zebridge_ddl_events` | table | DDL transport — the **INSERT** is what reaches the bridge over the WAL | drop it and schema changes stop reaching clients |
| `zebridge_gc_watermark` | table | one row; the GC watermark clients read before flushing an outbox (§7.5) | unpublish it and clients cannot tell whether a queued write is safe |
| `zebridge_user_tenants` | table | principal → tenant, the mapping RLS resolves against (§7.4) | the reach of every principal, including the sweeper, is defined here |
| `zebridge_catalogue` | table | one row per replicated table: a tenant column *or* a recorded `public_reason` (the CHECK forbids neither), plus the LWW columns | the config is a table — the bridge's rule maps and the sweeper's sweep set load from it; written by `zebridge_enable(...)` in the same transaction as the guards |
| `zebridge_grant_edge_writes(regclass)` | function | opens one table to edge writes (§7.4) | the only supported way; refuses `zebridge_ddl_events` by name |
| `zebridge_scope_publication_to_one_tenant(...)` | function | publishes a tenant-scoped table, policies first | ordering is load-bearing — it creates RLS *before* publishing |
| `zebridge_publication_guard_t` | event trigger | refuses a bare `ALTER PUBLICATION ... ADD TABLE` | an unscoped publish sends every row to every subscriber, silently |
| `zebridge_audit_publications()` | function | *is anything published without being scoped?* | the invariant a pass-through bridge cannot check for itself |
| `zebridge_audit_sweeper()` | function | tenants whose tombstones will never be reaped (§7.5) | the sweeper cannot report its own blind spot — RLS hides it from itself |
| `zebridge_ddl_trigger` / `zebridge_drop_trigger` | event triggers | capture DDL and drops | `DROP TABLE` never reaches `ddl_command_end`, hence two |
| `zebridge_prune_ddl_events()` | function | retention for the DDL audit trail | pure housekeeping; the bridge reads the WAL, never this table |
| `zebridge_is_internal_table(text)` | function | keeps the tracker's own rows out of the DDL feed | ⚠️ `zebridge_gc_watermark` is deliberately **not** internal — clients need it |
| `zebridge_install_write_guards(regclass, version, tombstone, tenant)` | function | attaches the `BEFORE UPDATE` / `BEFORE DELETE` / `BEFORE INSERT OR UPDATE` guards to one table (§7.3) | the version is only true if *every* writer stamps it, not just the bridge |
| `zebridge_guard_tenant()` | trigger function | on a tenant-routed table, resolves an absent tenant from `zb.principal` through `zebridge_user_tenants` — and fails closed when it cannot | a row with no routable tenant would reach no replica and be flagged by nothing |
| `zebridge_scope_writes_by_tenant(regclass, text)` | function | RLS for `bridge_writer` plus a unique `REPLICA IDENTITY` index over `(tenant, pk)` | without the index a DELETE carries the key alone and cannot be routed to a tenant (§9) |
| `zebridge_scope_reads_by_tenant(regclass, text)` | function | RLS for the reader's `SELECT`s, scoped by `zb.tenant`; installs `zebridge_tenant_fixed_t` | the generation producer's per-tenant content queries depend on it |
| `zebridge_refuse_tenant_change()` | trigger function | `zebridge_tenant_fixed_t`: refuses an UPDATE that moves a row to another tenant (a never-usable legacy value may be corrected) | the old tenant's replicas would keep the row: a change of custody is a new row (§6, Step 0: "A row's tenant never changes") |
| `zebridge_tenants_of(regclass, name)` | function | the producer's per-tick tenant set: distinct values in the data ∪ the tenants of `zebridge_user_tenants` | a new tenant's first row creates its chain on the next tick |
| `zebridge_limits` | table | one row per bridge instance (`slot`, `publication`, `max_row_bytes`), registered at boot by `zebridge_register_limits(...)` | the width budget every guard is baked from — never maintained by hand |
| `zebridge_register_limits(slot, publication, max_row_bytes)` | function, `SECURITY DEFINER` | the only writer of `zebridge_limits`; called by the reader connection at boot | the reader holds `EXECUTE` and no table write privilege |
| `zebridge_invite(principal, tenant, valid_for)` | function, `SECURITY DEFINER` | creates one enrollment invite and returns its code; refuses a revoked principal and a lifetime over 30 days. `bridge --invite` calls it | the only way to create an invite without the admin |
| `zebridge_inviter` | role, no login | may call `zebridge_invite()` and nothing else; the DBA grants it to a backend's login | an invite creator that cannot read, spend or delete invites |
| `zebridge_install_width_guard(regclass)` / `zebridge_rebudget_width_guard(regclass)` | functions | the per-table `BEFORE INSERT OR UPDATE` trigger refusing a row wider than the deployment's budget, and the cheap re-derivation of its body | the ingress check sees only edge writes; this one sees every writer |
| `zebridge_widest_row(regclass)` / `zebridge_oversized_defaults()` | functions | preflight's two width probes: the widest stored row, and a column `DEFAULT` that would break the budget on first insert | a `BASE_BUF` lowered below stored data is named at boot, not at 3am (§9) |
| `zebridge_timestamp_guard_t` | event trigger | refuses a `CREATE`/`ALTER TABLE` that introduces `timestamp without time zone` in `public` | §7.3's wire format and clamp need an absolute instant |
| `zebridge_merge_registers_t` | trigger, per table | installed by `zebridge_enable(register_cols => …)`: merges each accepted write into the stored `jsonb` document, refuses a non-object (22023) | §7.6, item 2c; COOPERATIVE_EDITING.md |
| `zebridge_generations` | table | the generation producer's memory: one row per built generation of a (tenant, table) — cutoffs, `has_full`, and the row count and delete count at the cutoff | the skip test compares against it; deletes on a tombstone-less table are seen only through those two counts |
| `zb_reader_all` / `zb_tenant_write` | RLS policies | the reader's scope (everything when `zb.tenant` is unset, one tenant plus the open tenant when set) and the writer's (the row's tenant must match the one derived from `zb.principal`, fail-closed) | the two ends of the tenant boundary, on the same GUCs the bridge sets |
| `zebridge_remove_write_guards(regclass)` | function | takes them off again | ⚠️ needed more often than it looks — with the delete guard on, only the sweeper can physically delete |
| `zebridge_bump_version()` / `zebridge_soft_delete()` | trigger functions | the guards themselves | attached per table, never globally; the column names must match that table's catalogue row |
| `zebridge_audit_write_guards()` | function | *which tables are guarded, on which columns?* | the guard columns must match the catalogue's `version_col`/`tombstone_col` — this is how you compare |

⚠️ **None of these are optional**, and none fail loudly if removed. Dropping the guard does
not break the bridge — it removes a refusal. Unpublishing the watermark does not error — it
removes a guarantee. That is why they are listed here rather than left to be discovered in
a SQL file.

---

## 9. Table requirements

Checked at bridge startup (`src/preflight.zig`) and again on every DDL event:

| table shape | consequence |
| --- | --- |
| single-column PK + `DEFAULT` | ✅ full support |
| single-column PK + `FULL` | ✅ full support, plus `old.*` and transitions |
| composite PK | ✅ full support — pagination compares the whole key as a row value |
| **no PK, any replica identity** | 🔴 **refused** (`no_primary_key`) — suspended, events dropped |
| `TRANSITION_RULES` without `FULL` | ⚠️ transitions can never fire — silently inert |
| column of an unsupported type | 🔴 **suspended** (`unsupported_column_type`) — CDC dropped, schema withheld (§3) |
| a row wider than the per-event buffer | 🔴 **suspended** (`row_too_large`) — the row fits no NATS message, so no CDC event can carry it. Fix by moving the oversized column out of the replicated table, or by raising `BASE_BUF` within what `max_payload` allows |
| the catalogue names a tenant column the table lacks | 🔴 **suspended** (`no_tenant_column`) |
| the tenant column is outside the replica identity | 🔴 **suspended** (`tenant_not_in_replica_identity`) — a DELETE would carry the key and nothing else, so it could not be routed to a tenant at all and rows would stay in every replica that held them |
| published, but neither tenant-scoped nor public in the catalogue | 🔴 **suspended** (`no_cdc_subject`) |
| more columns than one event can carry (`MAX_COLUMNS`) | 🔴 **suspended** (`too_many_columns`) — lifts on a restart or on a migration that fits |
| a schema descriptor wider than one event (`BASE_BUF`) | 🔴 **suspended** (`schema_too_large`) — lifts on a restart with a larger buffer, or on a migration that fits |

⚠️ These strings are the `reason` field of the suspension payload (§3). A client
switching on it should treat an unrecognised value as "suspended, cause unknown" rather
than as a parse error — the set can grow.

#### ⚠️ `BASE_BUF` is a one-way door

Every reason above except `row_too_large` describes the table's **shape**: the table's shape is wrong, no
client caused it, and quarantining the table is the right answer. `row_too_large` is the
exception — it is about a *row*, and rows arrive continuously.

**Raising `BASE_BUF` is free. Lowering it is not.** A row accepted under the old size stays
in the table, and nothing notices until somebody *touches* it — at which point CDC cannot
pack it and the table is suspended for every client. A configuration change today, an
outage weeks later, with nothing connecting the two.

Three layers guard it, because no single one can:

| layer | catches | misses |
| --- | --- | --- |
| **ingress size check** — the mutation payload against the buffer | a client sending an oversized row; the only DoS an ordinary writer could mount | rows the database itself expands |
| **preflight: widest stored row** | data written around the bridge, data predating it, and a `BASE_BUF` lowered below what is stored | a hazard with no rows yet |
| **preflight: oversized column `DEFAULT`** | the table that measures safe and breaks on its *first* insert | triggers and generated columns |

⚠️ The ingress check measures **what NATS delivered**, never a size the sender declares —
the sender is who it guards against. And it is a lower bound: the CDC event carries every
column plus its name, so a payload that already exceeds the buffer certainly will not fit,
and no legitimate write is refused.

⚠️ **A row can still become oversized without any mutation**, and that residue is
deliberately left to the reactive path — a `BEFORE` trigger or a generated column that
expands the row is a schema decision, and a bridge cannot police writes it never saw. What
it can do is name the problem at boot rather than at 3am, which is what the two preflight
checks are for.

**A table with no primary key is refused, not warned about.** Without a key a row
cannot be identified, so a DELETE could only be expressed as a full-row match — which
removes *every* duplicate where PostgreSQL removed one — and under at-least-once
delivery a redelivered INSERT has nothing to upsert on, so it duplicates. Neither is
fixable on the client. The bridge therefore publishes a suspension (§3), drops the
table's CDC events and withholds its schema, while every other table keeps
replicating. Fix it with a migration adding a primary key; recovery is automatic and
needs no restart.

`--strict-tables` inverts the default and refuses to *start* if any published table
lacks a key. Useful as a CI or staging gate, wrong as a default: one keyless table
would otherwise stop replication for every table, and a table created while the bridge
runs would turn a schema mistake into an outage.

**A composite primary key is ordinary.** It identifies rows exactly, so CDC is fully
correct and the chain's upsert conflicts on the whole key.

`REPLICA IDENTITY FULL` multiplies WAL volume on wide tables, so `DEFAULT` is a
legitimate trade. The decision is **per table** and belongs in your migrations. Note
that `FULL` does *not* rescue a keyless table: it satisfies PostgreSQL's own
UPDATE/DELETE check, but a replica still cannot identify a row.

---

## 10. Reference implementations

* `zb-client-ts/` — the client library every JavaScript consumer below imports: a core
  (`core.ts`, pure and fixture-pinned; the shared rules `scopeSeeding`, `caughtUpPosition`,
  `streamResume` and `mergeRegisters` come from libzb's `core.zig`, compiled to
  WebAssembly and loaded by `wasm-core.ts`), the shell (`libzb.ts`: schema watch, chain-first
  seeding, CDC apply, the §7 write path with outbox, optimistic apply, verdicts and
  echo-confirm), and two seams a host fills — storage and transport. Storage adapters:
  OPFS SQLite (browser), better-sqlite3 (Node), PGlite (browser or Node). The
  conformance fixtures (`fixtures/core-fixtures.json`) are the spec for every port.
* `libzb/` — the same core in Zig, behind a C ABI (`zb_call`, one JSON entry point), with
  a Python runner that answers the same fixtures; a SQLite client on top (`client.zig`)
  drives the read and write paths against the live stack and is the soak harness.
* `examples/05-tables/web-consumer/` — SolidJS in the browser over WebSocket, JWT credentials by default
  (`?auth=password` for a pre-operator broker). Implements §3–§7 in full through the
  library: it pops on `accepted` / `stale`, and on `row_deleted` / `rejected` reverts the
  local row (guarded — only if nothing else has touched it since) before popping,
  surfacing `row_deleted` rather than discarding the edit. `?engine=pglite` runs the same
  page on PostgreSQL (below). The browser is the *hardest* target; iOS and Android both
  ship SQLite natively, so a mobile port is largely a storage-adapter swap.

  The replica database name is timestamped by default — a fresh database every load, so
  the dev loop always exercises schema, seeding and CDC from empty. `?durable=1` (or
  `VITE_DURABLE`) keeps the library's default `dbPath`, a stable per-principal name,
  which is what makes `_zebridge_outbox` actually durable across reloads rather than
  rebuilt-away with everything else.
* `examples/04-node-consumer/` — a Node service on the same library: better-sqlite3 over
  TCP by default, `ZB_ENGINE=pglite` for a persisted PostgreSQL replica. Seeds, follows
  CDC, writes one full typed row through `mutate()` and reads it back.
* `examples/02-python-consumer/` — a Python consumer of the read path.
* `examples/03-elixir-consumer/` — an Elixir application used as a PostgreSQL-side producer (`PgProducer`:
  CRUD, bulk, streams of writes) to drive the stack under load.
* `examples/05-tables/web-consumer/zb-mutate.mjs` — the smallest end-to-end write: one envelope, and the
  verdict it produced. Useful as a first check that ingress is alive at all, since a
  verdict distinguishes "refused" from "never arrived", which silence does not.
* `emitter/` — Elixir producer used to generate load and drive chaos tests.

### Local engines

The client library runs the same code on every local engine. An application picks a
storage adapter once and writes no engine-specific code: `mutate()`, `query()`, the
outbox, verdicts, seeding, the tombstone rule and the UPDATE rule are identical.

Two engines are supported in the browser today: SQLite over OPFS (the default) and
PGlite — PostgreSQL compiled to WASM (`engine: 'pglite'`; `?engine=pglite` in
`examples/05-tables/web-consumer`). PGlite is "PG to PG": the wire carries JSON text for arrays and
`jsonb`, and booleans as booleans; SQLite stores the text, and PGlite parses it back
natively — so `query()` returns a real array for `text[]`, an object for `jsonb`, and
`numeric(20,8)` keeps its decimals.

The UPDATE-versus-upsert choice is about the row, not the engine. On both engines an
incoming UPDATE (a CDC echo or the client's own optimistic write) is applied as an
UPDATE of only the columns sent when the row exists locally, and as the upsert when it
does not. The reason is the same on both: an upsert evaluates its INSERT arm first, and
a partial payload fails NOT NULL there before the conflict clause runs.

What differs between engines lives in one object, the dialect, carried by the storage
adapter:

| concern | SQLite | PostgreSQL |
| --- | --- | --- |
| column types for DDL | the descriptor's `sqlite` block (§3) | the descriptor's `pg` block |
| table introspection | `PRAGMA table_info` | `pg_attribute` / `pg_index` |
| pause foreign keys for the bulk seed | `PRAGMA foreign_keys` | `session_replication_role` |
| defer foreign keys inside a transaction | `PRAGMA defer_foreign_keys` | `SET CONSTRAINTS ALL DEFERRED` (FKs declared `DEFERRABLE`) |
| change a foreign key | rebuild the table | `ALTER TABLE … DROP/ADD CONSTRAINT` in place |
| 64-bit integers, blobs, auto-increment | `INTEGER`, `BLOB`, `AUTOINCREMENT` | `BIGINT`, `BYTEA`, `BIGSERIAL` |
| placeholders | `?` | `$n`, rewritten by the adapter |
| a local write's array values | text as sent | array literal `{a,b}` |
| post-seed foreign-key check | `PRAGMA foreign_key_check` | one anti-join per constraint from `pg_constraint` |

Persistence is the same on both: the replica lives at `dbPath` (an OPFS file for
SQLite, `idb://` for PGlite), by default the stable per-principal
`zebridge_<principal>.sqlite3`; the example page passes a timestamped name unless
`?durable=1`.

Restart and replay are exercised by the Node consumer's persisted replica (a second run
resumes from its stored positions with nothing re-seeded) and by libzb's soak.

## 11. Liveness — KV bucket `live` ✅

The bridge cannot see its clients: it holds a slot and a lag, nothing about who is
reading and how far behind. Clients say so themselves, cooperatively.

**A client writes one key, its own:**

    subject  $KV.<kv.live>.<tenant>.<principal>          (kv.live is "live" in grammar.json)
             $JS.<domain>.API.$KV.<kv.live>.<tenant>.<principal>   with a JetStream domain
    payload  {"principal":"omar","tenant":"acme","ts":1757150000123,
              "streams":{"CDC_acme":1234,"CDC_PUBLIC":56},
              "pending":{"CDC_acme":0,"CDC_PUBLIC":3}}

- `<tenant>` is the tenant the client resolved (§6 "The Connection Flow"), `_default`
  for an unmapped principal; `<principal>` is its NATS user name. The per-principal
  grant allows this key, and the same key under the open tenant
  (`$KV.live.{{tag(tenant)}}.{{name()}}`, `$KV.live._default.{{name()}}`), and no other.
- With a JetStream domain (`js_domain` from /enroll), the beat goes through the
  domain's API, on the hub as behind a leaf: the hub maps `$JS.<domain>.API.$KV.>`
  onto its buckets, and does not announce a bare `$KV.>` across a leaf link. The grant
  then allows both forms of the key.
- `ts` is the client's clock, unix milliseconds. `streams` maps each CDC stream the
  client tails to the **last sequence it has applied** — the same number it persists
  as its position (§5 "Two positions").
- `pending` maps each stream to the `num_pending` JetStream reported with the last
  message the client applied on it: what the server still holds behind that message.
  A stream with no message applied yet since the client started is left out, and so is
  the whole field when no stream has one. Keys are sorted like `streams`.
- Cadence: libzb beats once per `heartbeatMs` (default 30 000; 0 disables) from
  inside `poll`, so a host that polls is a host that beats. The bucket keeps ONE value
  per key and carries a TTL (bridge `FLEET_TTL_SECONDS`, default 90): a client that
  stops beating drops out by itself. Nothing is ever deleted by hand.
- The beat is a report, never a request: a plain NATS publish, with no PubAck awaited
  and no retry. A lost beat is replaced by the next one, and a client whose beats never
  arrive drops out through the TTL. A failed beat is not an error a client should
  surface.

**The bridge reads the whole bucket** on its own cadence (`FLEET_POLL_SECONDS`,
default 60), asks JetStream for each named stream's head, and exposes on `/metrics`.
Head − applied alone would compare a head read now with a position up to one beat old:
under load it reads rate × beat age of lag for a client that is keeping up. `pending` is
counted by the server at the delivery, so it needs no clock and no timing.

| series | meaning |
| --- | --- |
| `bridge_fleet_clients_live{tenant}` | clients whose beat is inside the TTL, per tenant (`_total` across tenants) |
| `bridge_fleet_client_last_seen_seconds{tenant,principal}` | seconds since that client's `ts`, at the last poll |
| `bridge_fleet_client_lag_events{tenant,principal,stream}` | messages the client has still to apply (a published batch is one): its `pending`; 0 for a stream the client has not applied on since it started, when it reports `pending` for others; stream head − applied when the client reports no `pending` at all, or when its position has not moved since the previous poll while the stream holds more than it took (a stalled client) |
| `bridge_fleet_poll_timestamp_seconds` | when the bucket was last read |

The bridge never writes the bucket. It creates it if missing (with the TTL) and
reads it. A client that never beats never appears.


## Restricted leaf and admission transport

A root principal is one ASCII alphanumeric/underscore/hyphen token. A scoped principal has exactly two such tokens, `<leaf>.<device>`, at most 128 bytes total; the leaf namespace is at most 64 bytes. Route parsing takes the last two mutation tokens as table and operation, leaving the complete principal intact. Public mutation subjects and JSON bodies remain unchanged. PostgreSQL's `zebridge_leaf_scopes` defines namespace/tenant registration and optional regional enrollment URLs; membership/invite triggers enforce it. It is administrator-owned and cannot be enabled as an edge-writable application table.

Under `MUTATION_ADMISSION=1`, a separate service validates routes, rebuilds headers and publishes on `$ZB.mutation.<principal>`. `ZB-Original-Subject` retains the original route, `ZB-Client-Msg-Id` retains the client's verdict ID, and the durable deduplication ID is namespaced by principal. These headers are trusted only on the private route, which client JWTs cannot publish. The gateway forwards the original authorized reply inbox unchanged so JetStream produces the durable PubAck. A write is accepted only after persistence. The worker restores the route and original verdict ID; all of a principal's table/operation routes share one durable quota.

Query transport replies use `_INBOX.<principal>.query.<tenant>.<nonce>`; libzb and TS construct it internally. Leaf response publishing is restricted by that tenant token, and reply subscriptions by principal namespace. This is a client transport update without a public C ABI or request API change. Deploy it before restricted leaf keys. Other API replies keep the principal inbox prefix.

A seeding leaf combines `KV_generations_leaf_<tenant>` hub source projections, including `_default`, instead of consuming shared manifests. Object snapshots retain their normal names; mirror delivery uses `$ZB.MIRROR.<leaf>.>`, while the local keeper uses `$ZB.KEEPER.<leaf>.>` replies. `/nats-account` exposes only the public account JWT; pinned-operator trust refresh and the five-minute stale limit are described in [Leaf nodes](LEAF_NODES.md).

### Ordered ingress (version 1)

A descriptor with `ordering: 1` permits an envelope with `ordering: 1` and an immutable `predecessor` (message ID or null). It orders a client's writes across lanes; it does not make them an application transaction. Unversioned writes retain the legacy behavior. Upgrade init SQL and every queue reader before advertising or sending the ordered envelope; mixed old/new readers are not safe for this contract.

A client chooses each write's predecessor: by default the newest unsettled ordered write of that client (its tail), or one earlier write it names, or none, by sending the write without the envelope. The bridge accepts any predecessor whose ID carries the same client token (the ID does not name the principal; the receipt is resolved under the authenticated one) and whose creation time is not after the successor's. Two writes may name the same predecessor; either may run first. A write that names none has no predecessor and does not wait, which is a routing property, not a latency bound. Several predecessors per write are not part of version 1. The client API is in [CLIENTS](CLIENTS.md#ordering-a-write).

A client gives out a write's ID only once the write is durably queued, and refuses before queueing a write the GC floor already refuses. A write queued while offline that the floor overtakes before its first send is still dropped then, and a successor that named it waits until the bridge settles it: `PredecessorUnknown` once the dropped write is beyond the receipt horizon, or `MessageIdExpired` if the successor's own creation passes the horizon first.

The bridge checks the successor's own receipt and fingerprint first, then expiry, then its predecessor. Accepted, stale, rejected and row_deleted receipts release the successor for normal PostgreSQL judgment. `23503` remains a terminal rejection. An expired, unknown predecessor yields a durable `indeterminate/PredecessorUnknown` receipt without executing the successor; this propagates through its suffix.

An unresolved successor is committed to `zebridge_private.mutation_parked` in a short, separate transaction before its JetStream message is acknowledged. A notice on `<verdict-subject>.held` extends the client's retry timer; it never replaces the terminal verdict subject. The notice uses the advertised mutation timeout as its lease. Neither a dependency wait nor a release holds quota locks during application SQL. A batch checks and executes an eligible dependency prefix in predecessor order.

Release deletes the parked row and creates a credit in the application/receipt transaction. Counters charge parks plus unsettled credits. A released write's credit also retains pending terminal-verdict delivery, scoped to the releasing publication. The bridge obtains a JetStream PubAck for that verdict before clearing its delivery flag; only then can short credit settlement debit its quota. After a crash, the sweep resumes delivery. For a released write, the park credit publishes the terminal verdict; the lane that applied the write sends none of its own. If the bridge stops after JetStream stores the verdict but before PostgreSQL records delivery, recovery may publish it again. This matters because NATS can suppress an immutable resend inside its duplicate window even when the earlier execution's verdict was lost. A duplicate terminal publication is safe; dropping a pending delivery is not.

Parking quotas are database policy (`mutation_park_policy`), independent of queue storage: 1,000 rows / 64 MiB per principal and 1,000,000 rows / 1 GiB globally by default. Capacity refusal is retryable `failed/DependencyBacklogFull`. Execution failure attempts use the shared `mutation_max_deliver` value rendered by init SQL; dependency waits do not spend it. A bounded sweep also handles expiry and release when no new application writes arrive. Affinity scheduling and its performance measurements are separate from this correctness mechanism.

The release sweep is elected per database/publication with a session advisory lock. Its scope is one bounded sweep, not the bridge lifetime; it is released on return, error or connection loss. Transaction-scoped election cannot span the separate application and credit-settlement commits. The election holds no open transaction or quota locks. Other lanes continue pulling ordinary work. Periodic election is at most once per second per lane; a post-batch attempt is forced only after an ordered claim whose R1 snapshot saw park/credit work. The hint rides the receipt query, so empty ordered batches add no separate existence-check round trip.

The hot SQL functions disable JIT locally and `ordered_mutation_state` declares `ROWS 1`. This avoids spending hundreds of milliseconds compiling an empty recursive sweep when a deployment's PostgreSQL supports LLVM. It does not require a global `jit=off` setting. The SQL regression checks cold and warm empty sweeps below 50 ms with the caller's JIT enabled at PostgreSQL's default thresholds.

Sweep election requires the direct PostgreSQL connection already specified in DEPLOYMENT.md. A transaction-pooling proxy cannot preserve its session lock across the short release transactions.

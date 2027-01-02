# The two clients — what each does, and where they differ

Two client libraries speak the protocol.

| | libzb | zb-client-ts |
| --- | --- | --- |
| language | Zig core + shell, C ABI | TypeScript shell and core; four rules (`scope`, `streamResume`, `caughtUp`, `mergeRegisters`) come from libzb's core compiled to WebAssembly (`wasm/zb_core.wasm`, about 70 KB) |
| hosts | through its bindings: Python (`zb-python`), Kotlin/Java (`zb-android`), Dart/Flutter (`zb-dart`), React Native (`zb-react-native`); any other language through the C ABI directly | browser, Node |
| local engine | SQLite (a file), PostgreSQL (`dbUrl`; seeds through COPY), or DuckDB (`engine: "duckdb"`; libduckdb opened at run time; seeds through the appender; an analytical replica that DuckDB can open directly once libzb closes it) | SQLite (sqlocal, better-sqlite3), PGlite |
| SQLite version | 3.55.0 when compiled in (`-Dvendor=true`, every phone build), with the math functions (`sin`, `asin`, `radians`, `pow`, `floor`, `mod`…); otherwise the machine's | 3.41 or later (`unhex`, in the seed of a table with a BLOB); every backend bundles its own, newer: sqlocal's SQLite WASM 3.51, better-sqlite3's 3.53 — never the device's |
| large answers | `reply` puts an answer past `results.inline_max_bytes` in `res-<tenant>` and sends an envelope; `request` resolves it | the same, in `serve`'s reply and in `request` |
| being a service | `zb_client_serve` + the `requests` in `poll` + `zb_client_reply`: the host's loop answers; zb-python wraps it as `serve(tenants, handlers, queue)` | `serve({tenants, handlers, queue})`: async handlers, the library subscribes and replies |
| cooperative documents | `mergeRegisters` through `zb_call` (COOPERATIVE_EDITING.md); PostgreSQL merges what it accepts (`register_cols`) | `mergeRegisters`, imported (libzb's core, as WASM) |
| each write's outcome | the poll report's `outcomes` — `{msgId, version, table, columns, outcome, lostColumns?, rebasedAs?, reason?, sqlstate?, detail?}`, keyed by the `msgId` `mutate` returns — and `pending`, the outbox depth | `onVerdict(cb)`, keyed by the `version` `mutate` returns, and `pending()` |
| online or offline, for the UI | the poll report's `connected`; the Python, Kotlin and Dart wrappers also report when it changes (take it as true once connected) | `onStatus(cb)`: `connected`, `connecting` or `disconnected` |
| time left before the GC floor refuses a waiting write | the poll report's `floor_margin_ms`, present while writes wait and the floor is known: the oldest waiting write's version minus the floor this replica last received (at 0 or below it is refused, `PredatesGcWatermark`); read again at most every 10 s; a warning at most once an hour while it is under a day | `outboxStatus()` → `{pending, floorMarginMs}`, the same rule (`core.outboxFloorMargin`), run every 10 s for the same warning |
| on-demand answers | `zb_client_request` + `zb_client_ingest` | `request` + `ingest` |
| reply inbox | `_INBOX.<principal>`, from the `inbox_prefix` connection option — replies, KV watchers, object reads and pull consumers all land there, inside the principal's `_INBOX.<principal>.>` grant | the same, through nats.js's `inboxPrefix` |
| loop | host-driven: `sync`, `poll`, `flush` | self-driven: `connect()` runs it |
| tables followed | **one rule, both clients (`core.tableSet`, fixtures `tableSet`)**: `tables` is a list, or `"*"` for every published table; `ondemandTables` are held for their schema only, never seeded or tailed, rows through `ingest`; a name in both is on-demand; absent both, nothing is followed — and the TS client says so in its log | the same |
| tenants followed | every membership in `$KV.tenants.<principal>` (a set): one chain per tenant into one table, one CDC stream per tenant, watermarks per (table, tenant); `zb_client_join`/`zb_client_leave` at runtime; a join the credentials cannot read is refused, and a stream that becomes unreadable is set aside alone and named in the poll report (`unreadable`) | the first private membership, or the open tenant while it is the only membership |

## The first ten lines

The same shape in every language: one options object, the same keys, passed to a
constructor. The first run on a device needs only the bridge's URL and the invite your
backend handed it; later runs need nothing but the tables. Enrollment, the identity file,
the NATS URL and JWT renewal are the library's.

TypeScript (browser, Node):

```ts
import { ZeBridge } from '@zebridge/client';
const zb = new ZeBridge({ bridgeUrl: 'https://zb.example.com', invite: code, tables: ['orders'] });
await zb.connect();
zb.onChange('orders', refresh_ui_callback);
const open = await zb.query('SELECT * FROM orders WHERE status = ?', 'open');
await zb.mutate('orders', 'UPDATE', { id: 7 }, { status: 'done' });
```

Python:

```python
from zebridge import ZeBridge
with ZeBridge(bridge_url="https://zb.example.com", invite=code, tables=["orders"], on_change=refresh) as zb:
    open_ = zb.query("SELECT * FROM orders WHERE status = ?", "open")
    zb.mutate("orders", "UPDATE", {"id": 7}, {"status": "done"})
```

Kotlin (Android):

```kotlin
val zb = ZeBridge(mapOf("bridgeUrl" to "https://zb.example.com", "invite" to code, "tables" to listOf("orders")), context) { refresh_ui_callback() }
val open = zb.query("SELECT * FROM orders WHERE status = ?", "open")
zb.mutate("orders", "UPDATE", mapOf("id" to 7), mapOf("status" to "done"))
```

Dart (Flutter):

```dart
final zb = await ZeBridgeWorker.spawn({'bridgeUrl': 'https://zb.example.com', 'invite': code, 'tables': ['orders']});
zb.reports.listen((r) => refresh_ui_callback());
final open = await zb.query('SELECT * FROM orders WHERE status = ?', ['open']);
await zb.mutate('orders', 'UPDATE', {'id': 7}, {'status': 'done'});
```

React Native (iOS and Android), libzb through its Expo module — the host drives the loop:

```ts
import { Libzb } from '@zebridge/react-native';
const zb = await Libzb.connect({ bridgeUrl: 'https://zb.example.com', invite: code, tables: ['orders'], dbPath });
await zb.sync();                                     // seed and catch up
for (;;) { const r = await zb.poll(1000); if (r.changed_tables?.includes('orders')) refresh_ui_callback(); }   // on its own task
const open = await zb.query('SELECT * FROM orders WHERE status = ?', ['open']);
await zb.mutate('orders', 'UPDATE', { id: 7 }, { status: 'done' });
```

Any other language, through the C ABI, with JSON in and out. `zb_client_connect` returns `0` on failure and `zb_last_error()` says why; every other call returns JSON, with `{"error": …}` on failure:

```c
uint64_t h = zb_client_connect("{\"bridgeUrl\":\"https://zb.example.com\",\"invite\":\"…\",\"tables\":[\"orders\"]}");
zb_free(zb_client_sync(h));                 // seed and catch up
for (;;) zb_free(zb_client_poll(h, 1000));  // the loop, on its own thread: tail, verdicts, JWT renewal
char *rows = zb_client_query(h, "SELECT * FROM orders", "[]");  /* … */ 
zb_free(rows);
zb_client_close(h);
```

**The two table lists**:

- `tables` are seeded and followed live;
- `ondemandTables` get their schema only, and rows arrive when this client asks a service (`request`) and keeps the answer (`ingest`).

## Writes: what the library does for you

An app calls `mutate` and reads rows back with `query`. Everything between is the
library's, in both clients, and it is what PROTOCOL §7 requires of any client:

1. **Optimistic apply and outbox, in one transaction.** The row changes locally at once,
   and the write is queued in `_zebridge_outbox` in the same transaction, with the row's
   state before it. A crash cannot keep one without the other.
2. **Sent in the order it was written**, with a version stamp and a `msg_id`, so a retry
   is the same write, not a second one. Before sending, the queue is checked against the
   GC watermark: a write older than it is refused locally and its row restored.
3. **A verdict per write** (`mutation_ack.<principal>.<msg_id>`), and the library acts on it:

   | verdict | the library |
   | --- | --- |
   | `accepted` | drops the entry; the CDC echo confirms the row |
   | `stale` | drops the entry; rebases the write onto the winning row when their columns do not overlap, else surfaces it |
   | `row_deleted` | drops the entry and the local row |
   | `rejected` | drops the entry and restores the row's state before the write |
   | `failed` (`rate_limited`) | keeps the entry, holds the queue for `retry_after_ms` |
   | no verdict yet | keeps the entry and sends it again on the next flush; missed verdicts are read back from the `VERDICTS` stream |

4. **State only arrives through CDC.** A verdict is never data: the row the app sees is
   what PostgreSQL emitted, apart from the optimistic row still waiting for its echo.

### Ordering a write

On a table whose bridge offers ordering (`ordering: 1` in its write contract), each write chooses what it waits for. The contract is [PROTOCOL, Ordered ingress](PROTOCOL.md#ordered-ingress-version-1).

| mode | the write waits for | later writes |
| --- | --- | --- |
| default (the tail) | this client's newest unsettled ordered write, if any | it becomes the new tail |
| `after: <writeId>` | that earlier write of this client | it becomes the new tail |
| `independent` | nothing: it has no predecessor | the tail is left as it was |

- **libzb:** `zb_client_mutate_opts(…, opts_json)` with `{"after"}` or `{"independent": true}` (and `"version"`), returning `{"msgId"}`; zb-python `mutate(…, after=…, independent=True)`. **zb-client-ts:** `mutate(…, { after })` or `{ independent: true }`, returning `{ version }` as before, and `mutateWithId(…)` returning `{ version, writeId }`.
- **Dart/Flutter:** both `ZeBridge` and `ZeBridgeWorker` return a map from `mutate`. Pass its `msgId` to `mutateWith(table, op, key, values: values, after: parentId)`, or set `independent: true`.
- **Android:** `mutate(table, op, key, values, after = parent.getString("msgId"))` or `independent = true`. **React Native:** pass `{ after: parent.msgId }` or `{ independent: true }` as the fifth argument to `mutate`. Rebuild the native app when adding these options to an existing Expo build.
- **Swift (05-tables):** `try zb.mutate(table: ..., op: ..., key: ..., values: ...)` returns the ID as a string. Pass it as `after: parentId` or use `independent: true`.
- **An ID only for a write durably queued.** `msgId` / `writeId` is the outbox row's. A write refused before it was queued (the GC floor, a suspended table, a local transaction that failed) gives no ID: libzb returns an error, `mutateWithId` rejects, and `mutate` behaves as it always did (a refusal by the GC floor still reports `rejected` / `PredatesGcWatermark` once).
- **Refused before anything is written**, in both clients with the same words: `after` on a table whose bridge offers no ordering, an ID that is not a complete one of this client (the whole generated shape, canonically encoded, with this client's token; the principal is the bridge's to resolve), `after` with `independent`, a write whose own ID would equal the one it names (the same operation, key and version, on a clock at or behind it), and an empty caller-supplied version (its ID could not be named).
- **`after` names a write, not a row.** The named write may already have left the outbox: the bridge answers from its receipt. A rejected predecessor still releases the write, which PostgreSQL then judges on its own.
- **Branching.** Two writes may each name the same earlier write; either may run first, and a later default write follows whichever was queued last. Waiting for several writes at once is not offered.

### A write and its table incarnation

When the bridge asks for stamps (`incarnation` in a table's descriptor), each write carries the incarnation of the rows the user edited, and a write made against a table that has since been dropped and re-created is refused rather than applied to the new rows. The contract is [PROTOCOL §7.8](PROTOCOL.md#78-a-write-belongs-to-its-table-incarnation). Both clients behave the same way, with the same log lines.

- **A new edit can be refused before anything happens.** The local row is not changed and nothing is queued. The reasons:
  - `TableNotWritable`: the table does not accept writes;
  - `IncarnationUnknown`: the bridge cannot state the table's identity right now;
  - `ReplacementIncomplete`: the table's rows are being replaced; edit once the new rows are in.
- **How a refusal reaches the application.**
  - **libzb:** `zb_client_mutate` and `zb_client_mutate_opts` answer `{"error": "<reason>"}`, and zb-python, Dart, Android, React Native and Swift raise it.
  - **zb-client-ts:** `mutateWithId` rejects with `write not queued: <reason>`; `mutate` logs it and returns, as for the other refusals made before queueing.
- **A write already queued is never refused** by a later descriptor. It keeps its ID across restarts and gets its verdict.
- **A write that the re-creation made obsolete** is answered `rejected` with reason `TableIncarnationChanged`, through `onVerdict` (zb-client-ts) or the poll report's outcomes (libzb), once. The local rows of the new table are not touched, and nothing is reverted.
- **A dropped table keeps its stamped writes** in the outbox until the bridge answers them; unstamped writes of a dropped table are discarded, as before.

Last-write-wins is decided by PostgreSQL on the table's version column (and its tiebreak
column, on equal versions). The version, tombstone and tiebreak columns are the table's
`zebridge_catalogue` row, and every client learns them from the schema it receives.

⚠️ A client written from scratch, not on libzb or zb-client-ts, must do all four. Without
them it does not get a weaker guarantee, it loses writes: a write sent while offline and
not queued is gone, and one with no verdict looks the same whether it was applied or
refused.

## Bindings: the rule

A binding is the thin layer that gives one language libzb's C ABI. It may contain **only**:

1. **the declarations** of the C functions (types, freeing the returned strings);
2. **its language's thread model** — libzb drives a client from one thread: a worker thread (Python, Kotlin), an isolate (Dart), a loop the host already has;
3. **error mapping** — libzb's words (`{"error"}`, `zb_last_error`) into the language's exception;
4. **a default storage location** — the app-private directory where the platform has one.

**Behavior never goes in a binding.** A retry, a default value, a parsing rule, a renewal policy: libzb, where every binding gets it at once. Enrollment and renewal were built that way, and they cost the Kotlin and Dart bindings almost nothing. A binding with logic is a second implementation, and a second implementation drifts — the three Flutter examples' copies had, before `zb-dart` replaced them.

Each binding pins the ABI version it was written for (`ZB_ABI` / `zbAbi`), and `libzb/python/abi_check.py` fails when any pin disagrees with libzb.
The bindings today: `zb-python` (~300 lines), `zb-dart` (~600, the isolate worker included), `zb-android` (~430, JNI included), `zb-react-native` (an Expo module: ~150 lines of TypeScript, ~100 of Swift, ~80 of Kotlin). A new one — Swift, Go, Rust, Ruby — starts from the closest of them.

## The configuration keys, side by side

One vocabulary: the same key means the same thing in libzb's `opts_json` and in zb-client-ts's `new ZeBridge(opts)`, with the same default. An app passes what is about the app; what differs between platforms (storage, zstd, the NATS dial, crypto) the library decides — libzb by being native, zb-client-ts by its platform entry, which the bundler picks from package.json `exports` (`node`, `browser`).

| key | libzb (`opts_json`) | zb-client-ts (`ZeBridgeConfig`) |
| --- | --- | --- |
| `bridgeUrl` | ✅ where `invite` is redeemed (`/enroll`) and the JWT renewed (`/renew`); kept in the identity | ✅ the same, and where the grammar hash is fetched when `grammarHash` is unset |
| `invite` | ✅ first run only: with `bridgeUrl` and no stored identity, enrolls this device | ✅ the same |
| `identityPath` | ✅ where the identity is kept (JSON, mode 0600); default `<dbPath>.identity`, else `zebridge.identity`. On Android, a replica in the app's private folder keeps it in the app's `no_backup/` (Android backs up everything else, the device's key with it); an identity found beside the replica moves there once. On iOS it is flagged out of iCloud and computer backups (`kCFURLIsExcludedFromBackupKey`). Apps read who they are from the client (`principal`), never from this file | ✅ the same file on Node; a localStorage key in the browser |
| `natsUrl` | ✅ optional once enrolled; a comma-separated ordered endpoint list, replacing the whole enrolled list when supplied | ✅ the same; defaults to the identity's native list on Node and WebSocket list in the browser |
| `creds` | ✅ the .creds TEXT; wins over the identity | ✅ |
| `renewalUrl` | With static credentials, the bridge base URL for `/renew`. The client signs with its existing NKey. Renewed credentials stay in memory. | Same. Without a renewal endpoint the client exposes `credentialsRequired` (libzb poll reports `membership: "credentials_required"`). |
| `credsPath` | ✅ a .creds file | ✅ where there is a filesystem (Node) |
| `principal` | ✅ optional: the creds or the identity name it | ✅ the same (also the inbox prefix on both) |
| `password` | — (creds only) | ✅ dev shape, user/password |
| `grammarHash` | ✅ refuses to open on a mismatch | ✅ |
| `tables`, `ondemandTables` | ✅ list or `"*"` | ✅ the same rule |
| `dbPath` | ✅ SQLite or DuckDB file | ✅ a file (Node) or an OPFS name (browser) |
| — default | `zebridge_<principal>.sqlite3`, kept across runs | the same |
| `dbUrl` | ✅ a PostgreSQL replica | — |
| `engine` | `sqlite` \| `duckdb` | `sqlite` \| `pglite` (browser, Node) |
| `clientId` | ✅ the msg_id prefix and tiebreak value; default `c-<random>` | the same |
| `heartbeatMs` | ✅ (0 = off) | ✅ |
| `seedChunkRows` | ✅ | ✅ |
| `seedStreaming`, `seedStreamingAboveBytes` | ✅ | ✅ |
| `jsDomain` | ✅ | ✅ |
| `seedDomain` | ✅ optional leaf domain for generation manifests and objects; falls back to `jsDomain` | ✅ the same, for buffered and streaming seeds; schemas, membership, CDC and writes still use `jsDomain` |
| `caFile` | ✅ a PEM bundle of trusted roots for `https://` enrollment and renewal and every `tls://` endpoint, in place of the system's. Unset on iOS and Android, where Zig reads no trust store, libzb uses its own copy of Mozilla's bundle (refreshed by `libzb/scripts/refresh-roots.sh`) | — (the platform's TLS: the browser's; on Node its built-in roots, `NODE_EXTRA_CA_CERTS` for a private CA) |
| `bulkCdc`, `bulkStatement`, `cdcBatchEvents` | — (the DuckDB path is always bulk, SQLite per event) | ✅ tuning |
| `platform` | — (one build per platform) | asserts the entry the bundler picked |
| `storage`, `transport`, `connect`, `zstdDecompress`, `zstdDecompressStream`, `zstdCompress` | — | overrides, for a test or a storage of your own; an app never needs them |

A file-backed replica (`dbPath`: SQLite, DuckDB) has one synchronization owner at a time. The client takes a SQLite lock on `<dbPath>.lock`, named from the replica's real location (a symlink to the same file, or a symlinked directory, reaches the same lock), before it opens the replica and holds it until it closes; a second client on the same file, from either library, is refused with `ReplicaAlreadyInUse` (libzb: `connect` returns 0 and `last_error` says so; TypeScript: `connect()` throws). The OS frees the lock if the process dies. Reading the replica needs no lock. The empty `.lock` file stays beside the replica. PostgreSQL, browser and PGlite replicas are not covered.

Enrolled identities keep ordered native and WebSocket endpoint lists, assigned leaf first and hub second; older identities with only a singular URL remain usable. Connection failures try the next address with the same identity, replica and outbox. libzb's normal `poll` loop and TS's event loop share a 128-entry in-flight window with new writes and explicit flushes. A definitive verdict frees a slot immediately; TS also accepts a matching CDC echo. PubAcks and timeouts do not free slots. Reservations, retry deadlines and attempt counters persist in the outbox, so restarting cannot open another window over uncertain writes. Only unconfirmed entries back off (5 seconds rising to 60 seconds, plus jitter); a reconnect retries the existing window after up to five seconds of jitter, allowing fleet handshakes to complete before replay traffic. Healthy backlog has no per-pass pacing timer. Hosts must keep polling libzb; `flush_outbox` / `flushOutbox()` pumps the same window rather than bypassing it. Renewal saves updated lists for the next client instance; the active connection pool keeps the list it opened with. `natsUrl` accepts comma-separated addresses without changing C ABI 7. Secure and plaintext addresses cannot share a list, and each TLS connection checks its own URL's name. This does not yet switch away from a still-connected leaf whose hub link is down, nor move a healthy hub connection back when a leaf returns.

The Node adapter pins `@nats-io/transport-node` and `@nats-io/nats-core` to 3.5.0. Its TLS binding requires endpoint selection before TLS options are copied for each attempt; lifecycle guards and a test using the installed transport check that order. Revalidate those checks when upgrading NATS dependencies.

## TLS on iOS and Android

Use DNS names with matching DNS subject alternative names for native TLS endpoints. The vendored native TLS verifier does not accept a certificate containing only an IP subject alternative name; it fails closed. The endpoint scenario's loopback certificate carries both DNS and IP alternatives. Node and WebSocket clients verify IP URLs against IP alternatives.

libzb checks every `https://` (enrollment, renewal) and `tls://` (NATS) connection against
trusted root certificates. On macOS, Linux and Windows it reads the system's. On iOS and
Android it cannot: Zig, which libzb is written in, reads no trust store there. So libzb
carries its own: Mozilla's CA bundle, the one curl, Python's certifi, Debian's
`ca-certificates` and Node.js use, compiled into the iOS and Android builds only. When the
app passes no `caFile`, libzb writes the bundle once beside the replica (`zb-roots.pem`)
and uses it. An app ships no certificates, and every host on iOS or Android gets this from libzb.

Pass `caFile` yourself to trust something else: a private CA for a server of your own, or
only the roots your servers chain to (stricter, but a certificate from another CA is then
refused).

The roots are those of the libzb build: a CA that Mozilla adds or removes reaches users with
the next build. The bundle is refreshed before a release (`libzb/scripts/refresh-roots.sh`,
in [DISTRIBUTION](DISTRIBUTION.md#building)).

## Pinned by fixtures — identical by construction

One conformance suite, `zb-client-ts/fixtures/core-fixtures.json`, drives both cores (`core.ts` through `core.test.ts`, `core.zig` through `libzb/python/runner.py`). A rule in a fixture group cannot diverge without a test failing on one side.
The rules zb-client-ts takes from libzb's WebAssembly core (`wasm/zb_core.wasm`: `scope`, `streamResume`, `caughtUp`, `mergeRegisters`) are one implementation, so their groups check the module the package ships; `core.test.ts` also fails when that copy differs from libzb's build (`pnpm wasm` copies it).
The groups, 40 today: seedGate, chainPlan, fullPredates, scope, streamResume, position, caughtUp, fkKind, pgTsToWire, lsnToNumber, keyChange, upsert, delete, chainUpsert, chainRowParams, cdcBulk, columnDdl, fkClauses, createTable, rebuildSteps, diffColumns, fkDiffer, viewSteps, indexPlan, nextVersion, subjectSafe, envelope, normalizeVersion, hlcVersion, outboxWatermark, tombstoned, update, exists, pgArrayLiteral, heartbeat, shape, retyped, readOnlySql, tableSet, mergeRegisters.

Everything below the core — the shells — is where parity is by hand, and where this document earns its place.

## Parity matrix

✓ same behaviour · ≠ different · — not applicable · ✗ not built.

| contract | libzb | zb-client-ts |
| --- | --- | --- |
| enrollment from an invite: the key pair made on the device, the seed never sent, `/enroll` redeemed, the identity stored | ✓ | ✓ |
| one identity format: a file libzb writes, zb-client-ts on Node reads, and back | ✓ | ✓ |
| https enrollment and renewal | ✓ (on iOS and Android, against libzb's embedded roots, or `caFile`) | ✓ |
| JWT renewal: checked every eighth of the JWT's life (at most every 60 s), renewed with a quarter left, by signing with the device's key (`/renew`); the next reconnect uses the new JWT. Timed and stamped on the bridge's clock (`clock_offset` in the identity, taken from each JWT's `iat`); a stamp the bridge refuses comes back with its time and is retried once; a JWT that NATS refuses is renewed at once, whatever the clock says. libzb counts from its last JWT on a clock that keeps running while the phone sleeps and that the phone's settings cannot move, and renews at open when the stored offset is over 60 s; zb-client-ts counts on the device's clock | ✓ in `poll` | ✓ on a timer |
| purge on revocation (`bridge --revoke --purge`): the ban's `"purge": true`, or `/renew`'s 403 with it, deletes the replica and the stored identity | ✓ in the C layer after `poll` / `sync`; `zb_client_revoked` still answers 1, every other call `Revoked` | ✓ `purged` set, the replica deleted, the identity emptied |
| seed gate by stream seq, never by LSN | ✓ | ✓ |
| on-demand tables: schema followed, nothing seeded or tailed, rows from `request` + `ingest` | ✓ | ✓ |
| seeding scoped to gapped streams, shared route included | ✓ | ✓ |
| a chain older than the replica's position is refused | ✓ | ✓ |
| seed with foreign keys off, on again after | ✓ | ✓ |
| consumer floor from the seed's cutoff, not the tail | ✓ | ✓ |
| chain-orphan check (cutoff vs stream first seq) | ✗ | ✗ |
| a table with no chain yet | re-asks at every poll until seeded | the table stays registered and marked unseeded, its events held in the inbox; asked again every 15 s for as long as the connection lives |
| position persisted per batch, held and gated events included | ✓ | ✓ |
| quiet stream: stored 0 takes the tail | ✓ | ✓ |
| position beyond the stream's last seq = restart, reset | ✓ | ✓ |
| table existence decided from the database, not memory | ✓ | ✓ |
| rebuild copies data with foreign keys off | ✓ | ✓ |
| indexes dropped before ALTERs, synced on every outcome | ✓ | ✓ |
| schema changes applied | live, a KV watch drained at every poll | live, a KV watch |
| shape record: a re-key rebuilds empty + re-seeds, a re-type alters or rebuilds keeping rows | ✓ `_zbz_shape` | ✓ `_zebridge_shape` |
| a rebuild that cannot carry the rows degrades to emptied + re-seed | ✓ | ✓ |
| descriptor epoch above the stored one → watermark dropped, re-seed; a manifest below the descriptor's epoch refused | ✓ | ✓ |
| a chain object naming a column the replica lacks | wait for the next full | wait for the next full |
| suspended descriptor | table skipped this sync | table skipped, surfaced to the app |
| drop tombstone → local table dropped | ✓ | ✓ |
| CDC batch in one transaction, position in it | ✓ | ✓ |
| child before parent: held durably, retried, pruned by a seed past it or a drop | ✓ `_zbz_inbox` | ✓ `_zebridge_inbox` |
| foreign keys deferred inside a batch, isolated replay with holds when COMMIT refuses | ✓ | ✓ `defer_foreign_keys` + `applyBatchIsolated` |
| held events discarded when their row's DELETE goes by; multi-level holds released to a fixpoint | ✓ | ✓ |
| cascaded deletes idempotent | ✓ | ✓ |
| the duty outlives the instrument (tail, status watch) | reopen-then-swap; reopen from the stored position on a consumer death | tail loop with idle guard; status loop recreated until close |
| outbox durable, optimistic apply + queue in one transaction | ✓ | ✓ |
| version stamped by the client (HLC) | ✓ | ✓ |
| verdicts: accepted / stale / rejected / row_deleted, two revert targets | ✓ | ✓ |
| a write's ordering: the tail by default, `after` one earlier write, `independent`; an ID only for a write durably queued | ✓ C `zb_client_mutate_opts`, Dart `mutateWith`, Python/Android/React Native/Swift example `mutate` ([signatures](#ordering-a-write)) | ✓ `mutate(…, { after \| independent })`, `mutateWithId` |
| a stale UPDATE rebased onto the winning row when the columns are disjoint, dropped and surfaced when they overlap; the winner before or after the verdict, a slow clock | ✓ `mutate_at` stamps a write explicitly | ✓ `mutate(…, { version })` |
| each write's final outcome, once — applied, rebased, lost, deleted, rejected — and only for this client's own writes (another device of the same principal hears the verdict too) | ✓ poll report `outcomes` | ✓ `onVerdict` |
| a write with no socket queues in the outbox and goes out on the next connect | ✓ (the host's flush) | ✓ |
| the CDC echo that confirms a write carries the write's own stamp — another client's row on the same key is not our echo | — (settles on verdicts only) | ✓ |
| an UPDATE that changes a key column is refused before it is queued (`KeyChange`); rename = delete + create | ✓ core | ✓ core |
| the host can see refusals: cumulative verdict counts by status | ✓ `flush` report `verdicts{…}`; refusals printed with reason and detail | ✓ per-verdict log lines |
| the optimistic row carries the write's own stamp in the version column | ✓ | ✓ |
| `row_deleted` removes the local row (the server's word is "deleted"); `rejected` restores the before-image | ✓ | ✓ |
| the wire grammar compiled in; `grammarHash` at open refuses a fork; a bridge that cannot be reached does not block opening | ✓ `@embedFile`, `zb_grammar_hash()` | ✓ packaged copy, `grammarHashHex()`, pinned by test |
| missed verdicts recovered by direct get | ✓ | ✓ |
| a chain object past 2 MiB (a full with tombstones) | ✓ own chunk reader | ✓ pull-consumer reader with the object's SHA-256 checked (the object store's push reader stalls at 2 MiB, @nats-io/obj 3.4.0) |
| one seed per table at a time — a second request joins the one in flight | — (one sync path) | ✓ |
| the gap rule LIVE: a delivered sequence beyond stored + 1 is a hole the stream pruned under the consumer — re-seed at once, never read past it | ✓ per poll | ✓ per delivery |
| a chain whose cutoff fell off the stream is refused (`predates the stream`), the next generation awaited | ✓ | ✓ |
| outbox watermark gate before a flush | ✓ | ✓ |
| a failed optimistic echo still queues the write | ✓ | ✓ |
| liveness of the NATS connection | host-driven (`NoResponders` → reopen tails) | RTT poll every 10 s, re-sync on recovery |
| fleet heartbeat (PROTOCOL §11): a core publish, through `$JS.<domain>.API.` with a domain | on every poll and at sync end | from tenant resolution, before the seed |
| a command from another thread ends the poll's wait | `zb_client_wake(h)`, made by the bindings with every command | — (self-driven) |
| auth error named | ✓ `AuthorizationViolation` / `AuthExpired` from `poll` | ✓ the server's `error` status and `closed()`'s reason logged by name |
| the ban (`mutation_ack.<p>.revoked`): hang up now, stay hung up on reconnect, every call answers Revoked | ✓ `error.Revoked` | ✓ `revoked`, logged, closed |
| the wipe is explicit, never automatic | ✓ `zb_client_wipe` | ✓ `wipe()` |
| a principal with no tenant mapping (revoked, never enrolled) | tenant-scoped tables skipped audibly, public followed | same; a purged mapping's DEL marker reads as none |
| tenant revoked while connected | next connect | next connect |
| inbox pruning | ✓ (`_zbz_inbox`, pruned at the seed's lsn) | ✓ |
| zstd chain objects | built in | built in (Node: `node:zlib`; the browser: fzstd) |
| a chain step's apply | a msgpack cursor, rows sorted by key, transactions of `seedChunkRows` (50,000), bound straight from the payload, a 128 MB page cache while the seed lasts; 3 M rows in 11 s | the same sort, chunks and page cache over the decoded document; on SQLite a chunk is one statement through `json_each` (a BLOB as hex, back through `unhex`), row by row on PGlite; 3 M rows in 26 s |
| a `rate_limited` verdict (`failed`, `retry_after_ms`) | kept in the outbox, flushes held until the time has passed; counted as `rate_limited` on the flush report | kept, flushes held the same way |
| STRICT tables | every synced table is `CREATE TABLE … STRICT`; a replica from before is rebuilt once with the rows cast to the declared types | same, on the sqlite dialect (PGlite types its own columns) |
| the streaming seed (`seedStreaming`) | opt-in: the object read through a pull consumer eight chunks at a time and inflated through a window; on SQLite the rows are staged in a temp table, one index build sorts them on disk, pages come back in key order; 3 M rows in 23 s at 329 MB peak (the whole-object path: 11 s, 1.1 GB); a step below `seedStreamingAboveBytes` compressed (8 MiB) takes the whole-object path, so a delta never streams | ✓ opt-in, the same switches (`seedStreaming`, `seedStreamingAboveBytes`) |
| arrays | JSON text as the wire carries it (`json_extract` reads it); a local write stores JSON text too | SQLite: same; PGlite: the JSON text becomes the array literal on apply (`pgArrayValues`), native arrays in the replica |
| bytes (`bytea`, PostGIS) | BLOB; the host sees and sends `{"$bin": "<base64>"}` on the JSON card | BLOB; `Uint8Array` in and out (the Node example prints the same `$bin` marker) |
| pgvector (`vector`, `halfvec`, `sparsevec`), `bit(n)` | BLOB in the wire's normalised shape (sqlite-vec reads it); on the PostgreSQL engine, pgvector's text form on every apply (`core.vecLiteral`); on DuckDB `vector`/`halfvec` are `FLOAT[n]` from the list text, `bit` is `BIT`, `sparsevec` stays the BLOB | BLOB (`Uint8Array`); on the postgres dialect, the text form on apply (`vecLiteral`) |
| survives its host killed mid-seed | proven (`client_kill.py`) | not tested |
| killed mid-migration: first sight drops the watermark, a half-finished rebuild is adopted, no shape record → the physical key decides | ✓ | ✓ |
| `query()` cannot write — the bookkeeping is out of the application's reach | ✓ a READONLY SQLite connection | ✓ a read-only connection on Node; `core.isReadOnlySql` where there is one handle (OPFS, PGlite) |

## Divergences that matter, ranked

1. **Chain-orphan check** is built in neither. Retention ≥ cadence keeps it rare, not
   impossible.
2. **The TypeScript client follows one tenant.** A principal in several tenants gets the
   first private one, or the open tenant while it is the only membership. libzb follows every membership and can
   join or leave at runtime.

## What is tested, per client

Both clients walk every migration shape together in `migrate_both` (in the `owns` group of `scripts/scenarios/run.py`).
libzb carries the chaos program: `matrix`, `churn`, `cascade`, `client_gap`,
`shared_gap`, `client_kill`, `chain_kill`, `jwt_expiry`, `clockskew`, `fleet`,
`grammar_served`, `leaksoak`, and the swarm's Python workers. Enrollment is in the
battery through `jwt_expiry` (an invite redeemed with a tiny TTL), and renewal through
`jwt_renew` (both clients hold 40 s JWTs across 100 s, and recover from a clock estimate
2 h off either way). Real iPhone JWT renewal testing: `scripts/phone/renew`, libzb on an
iPhone 12 with 5-minute JWTs, the phone's clock moved by hand while the app ran and while
it was closed. The TypeScript client
is exercised by `objstore_race`, the swarm's Node/PGlite workers, the
Node consumer example, and the browser by hand. Nothing kills a TypeScript host
mid-seed, and the
browser path has no automated run at all.

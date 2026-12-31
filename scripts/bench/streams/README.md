# How many tenants one nats-server holds

Each tenant costs three streams on the hub: `CDC_<tenant>`, `READINGS_<tenant>` and the generations object store `gen-<tenant>` (stream `OBJ_gen-<tenant>`). `streams.py` creates them with the bridge's own settings (`src/bridge.zig`: limits retention, s2 compression, direct get on CDC, discard old on readings, a 2-minute duplicate window) on a private nats-server, then measures creation time, memory, reserved storage and the time to restart.

```sh
python3 -m venv venv && venv/bin/pip install nats-py
venv/bin/python streams.py --tenants 1000 --cdc-mib 16 --readings-mib 8 --file-store-gib 30
venv/bin/python streams.py --tenants 1000 --fill 100                    # 100 messages per CDC and per READINGS stream
venv/bin/python streams.py --tenants 1000 --cdc-mib 128 --readings-mib 64   # the default caps: where JetStream refuses
```

Linux only (it reads `/proc` for memory). Its server listens on 4322 and 8322, in `~/streams-run`, which it deletes at the end unless `--keep`; a stack already on 4222 is not touched.

## Measured on 2026-12-22

A 2-vCPU, 3.8 GB VPS with 35 GB free, nats-server 2.15.4, `max_file_store 30GB`.

| | 1000 empty tenants (16 + 8 MiB) | the same with 100 messages per stream | default caps (128 + 64 MiB) |
| --- | --- | --- | --- |
| Streams | 3000 in 10.2 s (about 1 ms each, steady) | 3000 | refused at the 160th tenant |
| Memory (RSS) | 15 → 178 MiB: about 55 KiB per stream, linear | 288 MiB while writing, 178 MiB after a restart | 46 MiB |
| Reserved storage | 23.4 GiB of 30 | 23.4 GiB | 30.0 GiB of 30 |
| Disk really used | 71 MB | 87 MB (14.3 MiB stored, s2) | 12 MB |
| Restart, until `/healthz` is ok | 3.1 s | 2.7 s | 0.2 s |

What it shows:

- **The number of streams is not the limit.** 3000 streams take about 180 MiB of memory and restart in under 3 s. Ten thousand tenants would be about 1.7 GiB for their empty streams, before the clients (about 1 MB of server memory per connected device: [OPERATIONS](../../../OPERATIONS.md#nats-streams-and-buckets)).
- **The byte caps are.** JetStream reserves each stream's `max_bytes` when the stream is created, empty or not, and refuses a stream that does not fit in `max_file_store`. The tenants a hub holds are `max_file_store ÷ (CDC_MAX_BYTES + READINGS_MAX_BYTES)`: with the defaults (192 MiB a tenant) a 1 TB disk holds about 5,000; at 16 + 8 MiB, about 40,000. The reservation is accounting: the disk fills only with what is written.
- **The object stores reserve nothing**: `gen-<tenant>` has no cap, so the fulls and deltas are outside this budget and need their own disk margin.
- **The check is per stream, not per tenant.** At the limit, the 160th tenant got its `CDC_` stream and was refused its `READINGS_` one. A bridge in that state refuses to start (`StorageResourcesExceeded`); the CDC stream left behind keeps its reservation until it is deleted or the caps are lowered.
- The fill rate (about 2,000 messages a second) is the script's, one acknowledged publish at a time, not the server's.

Choosing the caps: a cap must hold a tenant's window, not a fixed figure. `READINGS_MAX_BYTES` holds `READINGS_MAX_AGE_SECONDS` (one day) of that tenant's sensors; `CDC_MAX_BYTES` holds three cadences of its changes ([OPERATIONS](../../../OPERATIONS.md#troubleshooting): a cap that ends the window first is flagged by `bridge_cdc_window_short`).

⚠️ Add 64 MiB a tenant to these figures on a hub with a JetStream domain, as the generated conf has: the bridge also makes `KV_generations_leaf_<tenant>`, whose cap is fixed. The defaults then come to 256 MiB a tenant, and 16 + 8 MiB to 88: a 1 TB disk holds about 4,000 and 11,000.

Not measured here: the bridge's own boot over many tenants (one stream lookup per stream), and the clients.

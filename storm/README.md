# Reconnect storm

N real libzb clients (the published `zebridge` Python package, many in one process) started at once against a ZeBridge stack, timed: how long each takes to be synced, how fast one write reaches all of them, and how long they take to come back when NATS restarts. A test tool for a scratch server, never for a server in use.

## Once, on the server

The table, 10,000 rows in tenant `storm` ([setup.sql](setup.sql)), then N invites, then one identity per invite. The enrollment runs inside the server's network, at the bridge's own port, so a proxy's rate limit does not slow it (here with the compose stack of `deploy/compose`):

```sh
docker compose exec -T postgres psql -U postgres -d zebridge -v pub=zb_pub < setup.sql
docker compose exec -T postgres psql -U postgres -d zebridge -XAtc \
  "SELECT zebridge_invite('storm-' || lpad(i::text, 4, '0'), 'storm', interval '1 day') FROM generate_series(1, 500) AS i" > codes.txt
docker run --rm --network zebridge_default -v "$PWD":/storm python:3.13-slim sh -c \
  "pip install -q zebridge && python /storm/storm.py enroll /storm/codes.txt /storm/ids --bridge http://bridge:27434"
```

Then copy `ids/` to the machine that runs the storm. The identities are secrets: keep them there, 0700.

## The storm

```sh
python3 -m venv .venv && .venv/bin/pip install zebridge
.venv/bin/python storm.py run ids 100 --bridge https://bridge.example.com --markers 60
.venv/bin/python storm.py run ids 100 --bridge https://bridge.example.com --markers 60 --warm
```

- **Cold** (the default): each client starts with no replica and seeds the table.
- **Warm** (`--warm`): the replicas of the last run are kept, as after a server restart.
- **Markers** (`--markers S`): for S seconds, client 0 writes one row a second and every client records when each arrives. Restart NATS on the server during that time (`docker compose restart nats`): each client's longest gap is how long it took to come back.

It prints the median, the 95th percentile and the slowest time to synced, the marker latency, the longest gap per client, and the process's memory per client. `--json FILE` keeps every number.

## Soak

[soak.py](soak.py) is the other kind of test: not a storm on a throwaway server, but a small steady load on the hub in use, left running for a week. 50 clients in tenant `soak`; client 0 writes one row a second (updates, inserts and soft deletes, so the row count stays level); every hour, 3 readers are closed and opened again (one with its replica deleted, so it seeds again), and every replica must reach the writer's rows within 2 minutes. One JSON line per check goes to `soak.jsonl`; a check that fails prints `✗` and the ids that differ. JWT renewal happens on its own, once a day per client.

It runs on **another machine** (a small VPS), never on the hub's: load clients on the hub ran it out of memory once. On the hub it adds 50 connections, their consumers and one write a second. `scripts/scenarios/soak_smoke.py` runs it on a private stack in a few minutes, and proves that a damaged replica is reported.

Once, on the Mac, against the hub's database (prove which one first: `SELECT system_identifier FROM pg_control_system()`; the publication is the bridge's `BRIDGE_CDC_PUBLICATION`, `SELECT pubname FROM pg_publication`):

```sh
set -a; . ./.env.supabase; set +a
psql "$SB_ADMIN_URL" -v ON_ERROR_STOP=1 -v pub=my_pub -v tenant=soak -v rows=1000 -f storm/setup.sql
(umask 077; psql "$SB_ADMIN_URL" -XAtc "SELECT zebridge_invite('soak-' || lpad(i::text, 4, '0'), 'soak', interval '1 day') FROM generate_series(1, 50) AS i" > soak-codes.txt)
```

On the load machine (Debian or Ubuntu, Python 3.11 or later), as root, then the enrollment through the hub's proxy:

```sh
useradd -m soak && sudo -u soak mkdir -m 700 /home/soak/storm
scp storm/storm.py storm/soak.py storm/zb-soak.service soak-codes.txt root@LOAD:/home/soak/storm/ && rm soak-codes.txt   # from the Mac
chown -R soak: /home/soak/storm && cd /home/soak/storm
sudo -u soak python3 -m venv .venv && sudo -u soak .venv/bin/pip install -q zebridge==0.3.16  # the hub's version: bridge --version
sudo -u soak .venv/bin/python storm.py enroll soak-codes.txt ids --bridge https://bridge.zebridge.eu --parallel 2 && rm soak-codes.txt
install -m 0644 zb-soak.service /etc/systemd/system/ && systemctl daemon-reload && systemctl enable --now zb-soak
journalctl -u zb-soak -f
```

While it runs: Grafana's memory panels for the bridge and nats-server (flat, or creeping?), slot lag, the alerts. To compare the writer with PostgreSQL by hand, the md5 of a check line is this query's, run at the time of a check:

```sql
SELECT md5(string_agg(id || ':' || note, ',' ORDER BY id COLLATE "C")) FROM storm_items WHERE tenant_id = 'soak' AND deleted_at IS NULL;
```

At the end: `systemctl stop zb-soak` on the load machine (it also stops it at any moment), then on the hub revoke the 50 principals (`bridge --revoke soak-0001` … `soak-0050`, with the administrator's environment as for any revocation, OPERATIONS) and delete the rows: `DELETE FROM storm_items WHERE tenant_id = 'soak'`.

## Ramp

[ramp.py](ramp.py) puts pressure on the hub in use, in steps and under watch: 500, 1,000, 1,500, then 2,000 clients in tenant `ramp`, 15 minutes each, then seven more periods at 2,000 (2 h 45 in all). Client 0 writes one row a second. Every 15 minutes the writes pause: client 0 must hold what was written, and every replica exactly what client 0 holds. Two minutes into the first period at 2,000, all the connections are cut at once, and each client is timed back.

The clients run on a rented machine, never on the hub. One client takes about 9 MB there, so 2,000 need a machine with 30 GB of memory and 4,000 one with 60 GB. The script empties the replicas' write-ahead logs every 30 seconds: left to itself, libzb lets each one grow to 160 MB, and thousands of them fill the disk. [ramp.sh](ramp.sh) runs from the Mac and only reads the hub's numbers. It stops the clients when the hub has less than 4 GB of memory left, when NATS reports a slow consumer, when one stream has more than 15,000 consumers, or when NATS or the bridge restarts. A connection that drops is opened again. If the Mac sleeps or loses its network for longer than 90 seconds (`--guard-age`), the clients stop by themselves. They also stop when the rented machine has less than 2 GB of disk left.

Once, on the Mac, against the hub's database (prove which one first: `SELECT system_identifier FROM pg_control_system()`):

```sh
set -a; . ./.env.supabase; set +a
psql "$SB_ADMIN_URL" -v ON_ERROR_STOP=1 -v pub=my_pub -v tenant=ramp -v rows=1000 -f storm/setup.sql
(umask 077; psql "$SB_ADMIN_URL" -XAtc "SELECT zebridge_invite('ramp-' || lpad(i::text, 4, '0'), 'ramp', interval '1 day') FROM generate_series(1, 2000) AS i" > storm/ramp-codes.txt)
```

Then the machine, a rehearsal of a few minutes, and the run:

```sh
export GEN=debian@LOAD
storm/ramp.sh setup
storm/ramp.sh enroll storm/ramp-codes.txt && rm storm/ramp-codes.txt
storm/ramp.sh run --steps 20,60 --period 60 --hold 2 --cut-after 10
storm/ramp.sh run
```

`--rate 200 --writers 500` makes the first 500 clients write, 200 rows a second between them, each on rows of its own: this is what loads the bridge and PostgreSQL. `verdict_s` in the results is the time from a write to its verdict; a write that never gets one, or a row that is not as its writer left it, ends the run. There must be fewer writers than clients in the first step: the arrivals are timed at the clients that do not write.

Several rates, `--rate 50,100,200,400`, look for the limit: once every client is open, each rate gets a period. The first one the hub does not follow (95% of the verdicts in more than 2 seconds, `--max-verdict`) ends the run, and the last line gives the rate that held. When the clients could not even make the writes, it says so: the limit is then the load machine's, not the hub's. Every step is still checked row by row.

With `TRUTH`, a `psql` command, every replica is compared with PostgreSQL itself at each pause, client 0 like the others. `ramp.sh` runs it on the Mac: the load machine never reaches the database. For the hub in use, with `SB_ADMIN_URL` exported: `export TRUTH='psql "$SB_ADMIN_URL" -XAt'`. Without it, the replicas are compared with client 0, and when they differ, ask PostgreSQL which side is right.

`storm/ramp.sh stop` ends it at any moment. The results are in `storm/results/ramp-<date>/`: `ramp.jsonl` (one line per period), `ramp.log`, `hub.csv` (the hub's memory, load, connections and consumers, every 10 s), and `machine.csv`: the load machine's own figures over the same 10 s, to tell which side gave way. In it, `cpu_wait_pct` and `disk_wait_pct` are the share of the time in which some process waited for a CPU or for the disk, and `cpu_pct` is out of all the cores. The load average alone does not tell the two apart: the first ramp reached 104 on 16 cores while it used about 3 of them.

At the end, delete the rented machine: the identities are on it. Then, in the database, close the 2,000 accesses (`/renew` refuses them at once, and the JWTs they hold end within the day) and delete the rows:

```sql
DELETE FROM zebridge_user_tenants WHERE tenant_id = 'ramp' AND principal LIKE 'ramp-%';
DELETE FROM storm_items WHERE tenant_id = 'ramp';
```

### On a hub of its own

[compose-hub.sh](compose-hub.sh) makes a throwaway hub on a second rented machine, PostgreSQL included, with a release's Compose files, as [its README](../deploy/compose/README.md) tells everyone to: this is where services can be killed. It needs three DNS names pointing at that machine, "DNS only" with Cloudflare: `bridge-test.zebridge.eu`, `ws-test.zebridge.eu` and `nats-test.zebridge.eu` (`SUFFIX` for others).

```sh
export HUB=debian@TEST_HUB GEN=debian@LOAD BRIDGE=https://bridge-test.zebridge.eu
ACME_EMAIL=you@example.com storm/compose-hub.sh setup      # Docker, the stack, the ramp's table; ends with --diagnose
storm/compose-hub.sh invites 4000
storm/ramp.sh setup
storm/ramp.sh enroll storm/ramp-codes.txt && rm storm/ramp-codes.txt
storm/ramp.sh run --steps 20,60 --period 60 --hold 2 --cut-after 10 --rate 50 --writers 10
```

⚠️ `HUB` and `BRIDGE` go together, and without them `ramp.sh` turns to the hub in use.

`storm/compose-hub.sh distance 30` puts PostgreSQL 30 ms away (each round trip), until its container restarts or `distance 0`. `storm/compose-hub.sh kill nats` (or `postgres`, `bridge`) is a crash under load, and `crash` restarts the whole machine without flushing its disks; start the run with `GUARD=--allow-restart` first, or the watch ends it. `hub.csv` then has each service's memory and CPU (percent of one core), and `lag_bytes`: what the bridge has not confirmed to PostgreSQL.

Here the replicas are compared with PostgreSQL without asking. The speed first, then the crashes at about half the limit it found:

```sh
storm/ramp.sh run --steps 1000 --writers 200 --rate 50,100,200,400,800 --period 120 --settle 300 --hold 0
GUARD=--allow-restart storm/ramp.sh run --steps 1000 --writers 200 --rate 200 --period 300 --settle 300 --hold 2 --no-cut
```

### The write path alone

Full clients each keep a replica, and a machine full of them runs out before the hub does, at about 2,000 writes a second. `send` writes as the same enrolled devices do, one connection each, and waits for every verdict, but keeps no replica. It finds the hub's limit and says nothing about exactness, which stays the job of `run`.

```sh
storm/ramp.sh send --tenants 200 --rate 2000,4000,8000,16000 --seconds 20
```

With `--ordered`, a device sends a parent and its child at once, in order, as the client libraries do by default. It needs this column once; a child applied before its parent is then refused by PostgreSQL, and the rate is not held:

```sql
ALTER TABLE public.storm_items ADD COLUMN parent text REFERENCES public.storm_items(id);
```

The Compose route limits each device and each tenant to 100 writes a second (`MUTATION_RATE_PER_PRINCIPAL` in `.env`): set it to 0 for this, and compare `ZB_INGRESS_LANES`. With full clients at more than 1,000 writes a second, give `run` a shorter `--trim 3`, or the replicas' write-ahead logs fill the disk.

### Many tenants

The ramp puts every client in one tenant: that loads connections and fan-out. Many tenants load something else: each one has its own streams, and nats-server flushes each busy stream to disk on its own timer. `tenants` replaces `invites`, and makes two clients for each tenant, one that writes and one that reads:

```sh
storm/compose-hub.sh tenants 2000
storm/ramp.sh enroll storm/ramp-codes.txt && rm storm/ramp-codes.txt
storm/ramp.sh run --tenants 2000 --steps 4000 --writers 2000 --rate 200,400,800,1600 --period 120 --settle 300 --hold 0
```

The first `--writers` tenants are the busy ones: `--writers 500` leaves 1,500 of them idle. Every replica must hold its own tenant's rows and nobody else's, compared with PostgreSQL. To enroll another number of tenants, first delete the identities (`ramp/ids`) on the load machine.

During a run, in another terminal, `storm/compose-hub.sh flush 120` measures the disk flushes of nats-server and PostgreSQL. Expect the number of busy streams divided by `sync_interval`: 2,000 busy tenants at 5 s are about 400 a second. Compare settings with the same run each time:

```sh
storm/compose-hub.sh sync 3 15    # sync_interval 3 s, CONFIRM_HOLD_MS 15 s; restarts both, and prints what they now use
storm/compose-hub.sh sync 5 15
storm/compose-hub.sh sync 10 30
storm/compose-hub.sh restart nats     # and bridge: how long a restart takes with that many streams
```

Then the crash, at about half the limit found: `GUARD=--allow-restart storm/ramp.sh run --tenants 2000 --steps 4000 --writers 2000 --rate 400 --period 300 --settle 300 --hold 2`, and `storm/compose-hub.sh crash` during a period.

### Losing PostgreSQL's machine

[ha.sh](ha.sh) replaces the test hub's PostgreSQL by three, on three machines, under [Patroni](https://patroni.readthedocs.io): the hub (n1), the load machine (n2, a copy that never becomes the primary) and a third machine as strong as the hub (n3). The bridge reaches the primary through HAProxy, and the three talk over a private WireGuard network: open UDP port 51820 between them if the provider filters it.

```sh
export STANDBY=debian@THIRD                 # with HUB, GEN and BRIDGE as above
storm/ha.sh setup                           # ⚠️ empties the test hub, NATS and PostgreSQL
storm/compose-hub.sh invites 1000
storm/ramp.sh enroll storm/ramp-codes.txt && rm storm/ramp-codes.txt     # delete ramp/ids on the load machine first
GUARD=--allow-restart storm/ramp.sh run --steps 1000 --writers 200 --rate 200 --period 600 --settle 300 --hold 2 --no-cut
storm/ha.sh switch                          # in another terminal, during a period: the primary goes to n3
storm/ha.sh kill                            # its processes killed; or
storm/ha.sh crash                           # its machine; or
storm/ha.sh cut 60                          # its network
storm/ha.sh alone 60                        # no standby left: writes wait
```

Each command prints how long no write was accepted, and the ramp then compares every replica with PostgreSQL: an accepted write that is lost ends the run. The settings are the strict ones: a write is accepted once a second machine has it on disk (`synchronous_mode_strict`), and the bridge is never sent a change that machine lacks (`manage_synchronized_standby_slots`, with the bridge's slot created as a failover slot). Hence three copies: with two, losing one stops every write until it is back.

`compose-hub.sh kill postgres` and `distance` do nothing here, and the PostgreSQL columns of `hub.csv` are not its own.

### Losing any machine

[three.sh](three.sh) puts the whole hub on three machines: a NATS member, etcd and PostgreSQL on each; a bridge, admission and a sweeper on n1 and n3; the test devices on n2. One bridge works, the other waits.

```sh
export HUB=debian@N1 GEN=debian@N2 STANDBY=debian@N3
storm/three.sh setup                        # ⚠️ empties the three
storm/three.sh build . try1                 # only to try a change: this checkout's bridge, built on n2
storm/three.sh tenants 300 2                # 300 tenants, two devices each
storm/three.sh try 1000 60 crash            # 1,000 writes a second for 60 s; after 20 s the machine of the working bridge is lost
LATE=5 storm/three.sh try 1000 60 crash     # the same while thousands of writes wait for their parent
storm/three.sh try 1000 60 switch           # a planned change of primary
```

`try` sends parents and children, sends again what gets no answer, and ends with the rows found in PostgreSQL, the children without a parent, and each moment without a write. Rows must equal `sent`. Never build during a run: the compiler takes the memory of the machine that runs the devices.

`scripts/scenarios/ramp_smoke.py` runs it on a private stack with 110 clients in about six minutes, 55 of them writing in one part, and proves that a damaged replica (client 0 included), a write PostgreSQL lost, a silent guard and a hub past its limits each end the run, and that rising rates stop at the limit. It also runs 20 tenants, and proves that a neighbour's row in one replica ends the run.

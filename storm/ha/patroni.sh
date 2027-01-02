#!/bin/sh
# One PostgreSQL under Patroni. NAME, ME (this node's address), ETCD (host:port,...), NOFAILOVER (true: a copy, never the primary), SLOT, SUBNET, PG_ADMIN_PASSWORD, PG_REPL_PASSWORD.
set -eu
umask 077
cat > /tmp/patroni.yml <<YML
scope: zb
name: $NAME
restapi: {listen: "$ME:8008", connect_address: "$ME:8008"}
etcd3: {hosts: "$ETCD"}
bootstrap:
  dcs:
    ttl: 30
    loop_wait: 10
    retry_timeout: 10
    # etcd unreachable but the other PostgreSQL still answers: the primary stays
    failsafe_mode: true
    # A commit answers once the standby has it on disk. No standby: writes wait, none is accepted on one machine.
    synchronous_mode: true
    synchronous_mode_strict: true
    synchronous_node_count: 1
    # The bridge is never sent a change the standby does not have (its slot must be failover => true)
    manage_synchronized_standby_slots: true
    # Patroni drops the slots it does not know; PostgreSQL itself copies this one to the standby
    ignore_slots:
    - {name: "$SLOT", type: logical}
    postgresql:
      use_pg_rewind: true
      use_slots: true
      parameters:
        wal_level: logical
        synchronous_commit: "on"
        sync_replication_slots: "on"
        hot_standby_feedback: "on"
        wal_log_hints: "on"
        max_connections: 200
        max_replication_slots: 10
        max_wal_senders: 10
        max_slot_wal_keep_size: 20GB
        # for pg_rewind: a former primary needs its own WAL back to the checkpoint before the takeover
        wal_keep_size: 2GB
        wal_sender_timeout: 15s   # a lost synchronous standby is replaced after this, and no commit succeeds before
  initdb: [{encoding: UTF8}, {locale: C.UTF-8}]
tags: {nofailover: ${NOFAILOVER:-false}}
postgresql:
  listen: "$ME:5432"
  connect_address: "$ME:5432"
  data_dir: /var/lib/postgresql/data
  bin_dir: /usr/lib/postgresql/18/bin
  # a former primary that cannot be rewound is copied again from the new one, instead of staying out
  remove_data_directory_on_rewind_failure: true
  remove_data_directory_on_diverged_timelines: true
  authentication:
    superuser: {username: postgres, password: "$PG_ADMIN_PASSWORD"}
    replication: {username: replicator, password: "$PG_REPL_PASSWORD"}
  parameters: {unix_socket_directories: /var/run/postgresql}
  pg_hba:
  - local all all trust
  - host all all $SUBNET scram-sha-256
  - host replication replicator $SUBNET scram-sha-256
YML
exec patroni /tmp/patroni.yml

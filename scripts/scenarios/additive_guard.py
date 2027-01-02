#!/usr/bin/env python3
"""An installed app outlives a migration: on a table devices write to, a column must not become required.

  Refused, the table left as it was: NOT NULL without a default on an empty table, SET NOT NULL after ADD COLUMN, DROP DEFAULT.
  Accepted: a nullable column, one with a default, an identity, another column of a table that has required ones, a new key,
  a table devices do not write to, and anything with the guard disabled. A dropped or renamed column: a warning.
  Ten days after a table's last migration, all of it still holds, and a re-typed column still forces a re-seed.

Private database, PostgreSQL only.
"""
import os
import pathlib
import subprocess
import sys
import uuid

import zb

DB = "zb_additive_" + uuid.uuid4().hex[:8]
BRIDGE = os.getenv("ZB_BRIDGE_BIN", str(zb.ROOT / "zig-out/bin/bridge"))
PSQL = [zb._psql_binary(), "-X", "-h", "127.0.0.1", "-p", os.getenv("ZB_TEST_PG_PORT", "5432"), "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-Atq"]
good = []


def run(sql, db=DB):
    return subprocess.run([*PSQL, "-d", db], input=sql, capture_output=True, text=True)


def must(sql, db=DB):
    r = run(sql, db)
    if r.returncode: raise RuntimeError(r.stderr[-900:])
    return r.stdout.strip()


def check(ok, text):
    (zb.ok if ok else zb.bad)(text); good.append(bool(ok))


def columns(t): return must(f"SELECT string_agg(attname || attnotnull || atthasdef, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = '{t}'::regclass AND attnum > 0 AND NOT attisdropped")


def refused(t, sql, what):
    before, r = columns(t), run(sql)
    check(r.returncode and "migration rejected" in r.stderr and "DEFAULT" in r.stderr and columns(t) == before, f"refused: {what}" + ("" if r.returncode else " — ACCEPTED"))


def accepted(sql, what, says=""):
    r = run(sql)
    check(r.returncode == 0 and says in r.stderr, f"accepted{' with a warning' if says else ''}: {what}" + (f" — {r.stderr[:200]}" if r.returncode or says not in r.stderr else ""))


def table(t, writable="true"):
    must(f"CREATE TABLE {t} (id text PRIMARY KEY, tenant_id text NOT NULL, title text NOT NULL, n int, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
         f"SELECT count(*) FROM zebridge_enable('public.{t}'::regclass, writable => {writable}, tenant_col => 'tenant_id', version_col => 'updated_at', tombstone_col => 'deleted_at', publication => 'ag_pub', dry_run => false)")


def main():
    env = dict(os.environ, DATABASE_READER_URL=f"postgres://{DB}_r:x@127.0.0.1/{DB}", DATABASE_WRITER_URL=f"postgres://{DB}_w:x@127.0.0.1/{DB}", TARGET_DB=DB, BRIDGE_CDC_PUBLICATION="ag_pub")
    must(f'CREATE DATABASE "{DB}"', "postgres")
    try:
        init = subprocess.run([BRIDGE, "--init-sql"], env=env, capture_output=True, text=True, check=True).stdout
        must(init)
        table("notes"); table("readonly", "false")
        refused("notes", "ALTER TABLE notes ADD COLUMN p int NOT NULL", "NOT NULL without a default, on an empty table")
        must("INSERT INTO notes (id, tenant_id, title) VALUES ('1', 'acme', 'x')")
        refused("notes", "BEGIN; ALTER TABLE notes ADD COLUMN p int; UPDATE notes SET p = 1; ALTER TABLE notes ALTER p SET NOT NULL; COMMIT", "ADD, fill, SET NOT NULL, in one transaction")
        accepted("ALTER TABLE notes ADD COLUMN p int", "a nullable column")
        refused("notes", "UPDATE notes SET p = 1; ALTER TABLE notes ALTER p SET NOT NULL", "SET NOT NULL later")
        accepted("ALTER TABLE notes ADD COLUMN q int NOT NULL DEFAULT 0", "NOT NULL with a default")
        refused("notes", "ALTER TABLE notes ALTER q DROP DEFAULT", "DROP DEFAULT of a NOT NULL column")
        accepted("ALTER TABLE notes ADD COLUMN serial_no bigint GENERATED ALWAYS AS IDENTITY", "an identity column")
        accepted("ALTER TABLE readonly ADD COLUMN p int NOT NULL", "NOT NULL on a table devices do not write to")
        accepted("ALTER TABLE notes DROP COLUMN p", "a dropped column", "must be updated first")
        accepted("ALTER TABLE notes RENAME COLUMN n TO m", "a renamed column", "must be updated first")
        accepted("ALTER EVENT TRIGGER zebridge_additive_guard_t DISABLE; ALTER TABLE notes ALTER q DROP DEFAULT; ALTER EVENT TRIGGER zebridge_additive_guard_t ENABLE", "on purpose, the guard disabled")
        accepted("ALTER TABLE notes ADD COLUMN r text", "another column, after that")

        table("keyed")
        accepted("BEGIN; ALTER TABLE keyed DROP CONSTRAINT keyed_pkey CASCADE; ALTER TABLE keyed ADD COLUMN uid uuid; UPDATE keyed SET uid = gen_random_uuid(); ALTER TABLE keyed ADD PRIMARY KEY (uid); COMMIT", "a new primary key")

        must("UPDATE zebridge_ddl_events SET emitted_at = now() - interval '10 days'; CREATE TABLE other (id int PRIMARY KEY)")
        check(int(must("SELECT count(*) FROM zebridge_ddl_events WHERE table_name = 'notes'")) == 1, "ten days and another table's migration later, one definition of 'notes' is kept")
        epoch = lambda: int(must("SELECT seed_epoch FROM zebridge_catalogue WHERE tbl = 'notes'"))
        was = epoch(); must("ALTER TABLE notes ALTER m TYPE text")
        check(epoch() == was + 1, "a column re-typed ten days later still forces a re-seed")
        must(init); check(True, "the setup applies again")
        return all(good)
    finally:
        run(f'DROP DATABASE IF EXISTS "{DB}" WITH (FORCE)', "postgres"); run(f'DROP ROLE IF EXISTS "{DB}_r"; DROP ROLE IF EXISTS "{DB}_w"', "postgres")


if __name__ == "__main__":
    sys.exit(0 if main() else 1)

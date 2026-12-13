# sql_stream_store_actors_sqlite

SQLite cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_sqlite, "1.0.0"},
    {sql_stream_store_actors_sqlite, "1.0.0"}
]}.
```

That pulls `sql_stream_store_actors` and, through the store, `esqlite`. This package does not depend on `esqlite`, `sql_stream_store_sqlite`, or another dialect. A missing driver fails when this adapter is used, not when it compiles.

## Usage

The database file and the store schema must already exist. Use the same `connect` fun as the store. Each call connects, runs one statement, and closes. There is no schema prefix. SQLite tests do not start Docker.

`start_link/1` puts `app => sql_stream_store_actors_sqlite` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `streams` in the sibling store's `Tables.sql`.

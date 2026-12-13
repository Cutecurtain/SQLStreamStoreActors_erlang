# sql_stream_store_actors_postgres

Postgres cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_postgres, "1.0.0"},
    {sql_stream_store_actors_postgres, "1.0.0"}
]}.
```

That pulls `sql_stream_store_actors` and, through the store, `epgsql`. This package does not depend on `epgsql`, `sql_stream_store_postgres`, or another dialect. A missing driver fails when this adapter is used, not when it compiles.

## Usage

The database and the store schema must already exist. Use the same `connect` fun as the store. Each call connects, runs one statement, and closes. It does not take the store's connection.

`schema` defaults to `<<"dbo">>`. `start_link/1` puts `app => sql_stream_store_actors_postgres` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `streams` in the sibling store's `Tables.sql`.

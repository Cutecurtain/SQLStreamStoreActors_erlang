# sql_stream_store_actors_mssql

SQL Server cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_mssql, "1.0.0"},
    {sql_stream_store_actors_mssql, "1.0.0"}
]}.
```

That pulls `sql_stream_store_actors`. `odbc` is OTP. This package does not start it, and it does not depend on a store app or another dialect. A missing store fails when the caller uses one.

## Usage

The database and the store schema must already exist. Use the same `connect` fun as the store. Each call connects, runs one statement, and closes. `schema` defaults to `<<"dbo">>`.

`start_link/1` puts `app => sql_stream_store_actors_mssql` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `Streams` in the sibling store's `CreateSchema.sql`.

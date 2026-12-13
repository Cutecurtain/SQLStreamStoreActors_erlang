# sql_stream_store_actors_mysql

MySQL cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_mysql, "1.0.0"},
    {sql_stream_store_actors_mysql, "1.0.0"}
]}.
```

That pulls `sql_stream_store_actors` and, through the store, `mysql`. This package does not depend on `mysql`, `sql_stream_store_mysql`, or another dialect. A missing driver fails when this adapter is used, not when it compiles.

## Usage

The database and the store schema must already exist. Use the same `connect` fun as the store. Each call connects, runs one statement, and closes. The connection's database is the scope. There is no schema prefix.

`start_link/1` puts `app => sql_stream_store_actors_mysql` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `streams` in the sibling store's `Tables.sql`. Do not shorten `id_original`. The cursor table has no `id_original` column. The lookup is inside the SQL, against `streams`.

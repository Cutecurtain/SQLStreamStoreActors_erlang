# sql_stream_store_actors_mssql

SQL Server cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_mssql, "1.1.0"},
    {sql_stream_store_actors_mssql, "1.3.0"}
]}.
```

That pulls `sql_stream_store_actors`. `odbc` is OTP. This package does not start it, and it does not depend on a store app or another dialect. A missing store fails when the caller uses one.

## Usage

The database and the store schema must already exist. Use the same `connect` fun as the store. Each call connects, runs one statement, and closes. `schema` defaults to `<<"dbo">>`. This application does not start `odbc`.

```erlang
application:ensure_all_started(sql_stream_store_mssql),
application:ensure_all_started(sql_stream_store_actors),

Connect = fun() ->
    odbc:connect(
        "Driver={ODBC Driver 18 for SQL Server};"
        "Server=127.0.0.1,1433;Uid=sa;Pwd={password};"
        "Database=events;Encrypt=no",
        []
    )
end,

{ok, Pid} = sql_stream_store_mssql_store:start(#{
    connect => Connect,
    schema => <<"dbo">>,
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_mssql_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_mssql_store, Pid),

{ok, Cursor} = sql_stream_store_actors_mssql:start_link(#{
    connect => Connect,
    schema => <<"dbo">>
}),
ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),

{ok, _Actor} = sql_stream_store_actors:start_link(#{
    store => Store,
    cursor => Cursor,
    id => <<"counter-1">>,
    module => counter
}).
```

`start_link/1` puts `app => sql_stream_store_actors_mssql` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application. The callback is in [sql_stream_store_actors](../sql_stream_store_actors/README.md). `ensure_schema/1` creates the cursor table. It does not create `streams`. `Encrypt=no` matches the store README: no certificate is installed, and Driver 18 encrypts by default.

The adapter is not a process, so OTP does not call `format_status/1`. Actor and tree status already hide the runtime map, including the cursor. A caller that prints a cursor state can call `format_status/1` to hide `connect`. That fun can close over a password. `start_link/1` and `exec/3` errors do not include the connect fun, the option map, or bind parameters.

1.3.0 upgrades the 1.2.0 adapter with `.appup`. The instruction is `load_module`.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `Streams` in the sibling store's `CreateSchema.sql`.

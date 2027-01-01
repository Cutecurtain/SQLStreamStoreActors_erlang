# sql_stream_store_actors_postgres

Postgres cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_postgres, "1.1.0"},
    {sql_stream_store_actors_postgres, "1.3.0"}
]}.
```

That pulls `sql_stream_store_actors` and, through the store, `epgsql`. This package does not depend on `epgsql`, `sql_stream_store_postgres`, or another dialect. A missing driver fails when this adapter is used, not when it compiles.

## Usage

The database and the store schema must already exist. Use the same `connect` fun as the store. Each call connects, runs one statement, and closes. It does not take the store's connection.

```erlang
application:ensure_all_started(sql_stream_store_postgres),
application:ensure_all_started(sql_stream_store_actors),

Connect = fun() ->
    epgsql:connect(#{
        host => "127.0.0.1",
        username => "postgres",
        database => "events",
        port => 5432
    })
end,

{ok, Pid} = sql_stream_store_postgres_store:start(#{
    connect => Connect,
    schema => <<"dbo">>,
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_postgres_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_postgres_store, Pid),

{ok, Cursor} = sql_stream_store_actors_postgres:start_link(#{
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

`schema` defaults to `<<"dbo">>`. `start_link/1` puts `app => sql_stream_store_actors_postgres` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application. The callback is in [sql_stream_store_actors](../sql_stream_store_actors/README.md). `ensure_schema/1` creates the cursor table. It does not create `streams`.

The adapter is not a process, so OTP does not call `format_status/1`. Actor and tree status already hide the runtime map, including the cursor. A caller that prints a cursor state can call `format_status/1` to hide `connect`. That fun can close over a password. `start_link/1` and `exec/3` errors do not include the connect fun, the option map, or bind parameters. A query error is `{error, {SQLSTATE, Codename}}`. Message and Extra are dropped. A connect fun that returns neither `{ok, Conn}` nor `{error, Reason}` is `{error, bad_connect}`.

1.3.0 upgrades the 1.2.0 adapter with `.appup`. The instruction is `load_module`.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `streams` in the sibling store's `Tables.sql`.

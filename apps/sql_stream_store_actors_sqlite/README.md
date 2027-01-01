# sql_stream_store_actors_sqlite

SQLite cursor adapter. One module. SQL is `priv/actor_supervisor_cursor.sql`.

## Depend

```erlang
{deps, [
    {sql_stream_store_sqlite, "1.1.0"},
    {sql_stream_store_actors_sqlite, "1.3.0"}
]}.
```

That pulls `sql_stream_store_actors` and, through the store, `esqlite`. This package does not depend on `esqlite`, `sql_stream_store_sqlite`, or another dialect. A missing driver fails when this adapter is used, not when it compiles.

## Usage

The database file and the store schema must already exist. `connect` opens that file. Each call connects, runs one statement, and closes. It does not take the store connection. There is no schema prefix. SQLite tests do not start Docker.

```erlang
application:ensure_all_started(sql_stream_store_sqlite),
application:ensure_all_started(sql_stream_store_actors),

Path = "/var/lib/events/store.sqlite",
Connect = fun() -> esqlite3:open(Path) end,

{ok, Pid} = sql_stream_store_sqlite_store:start(#{
    path => Path,
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_sqlite_store, Pid),

{ok, Cursor} = sql_stream_store_actors_sqlite:start_link(#{connect => Connect}),
ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),

{ok, _Actor} = sql_stream_store_actors:start_link(#{
    store => Store,
    cursor => Cursor,
    id => <<"counter-1">>,
    module => counter
}).
```

`path` is a string, the kind `esqlite3:open/1` accepts. `start_link/1` puts `app => sql_stream_store_actors_sqlite` in the state. The machine loads `priv/actor_supervisor_cursor.sql` from that application. The callback is in [sql_stream_store_actors](../sql_stream_store_actors/README.md). `ensure_schema/1` creates the cursor table. It does not create `streams`.

The adapter is not a process, so OTP does not call `format_status/1`. Actor and tree status already hide the runtime map, including the cursor. A caller that prints a cursor state can call `format_status/1` to hide `connect`. That fun can close over a password. `start_link/1` and `exec/3` errors do not include the connect fun, the option map, or bind parameters. A bad option map is `{error, bad_options}`. A connect fun that returns neither `{ok, Conn}` nor `{error, Reason}` is `{error, unexpected_connect}`.

1.3.0 upgrades the 1.2.0 adapter with `.appup`. The instruction is `load_module`.

The contract, including bind order, is [docs/cursor.md](../../docs/cursor.md). Casing follows `streams` in the sibling store's `Tables.sql`.

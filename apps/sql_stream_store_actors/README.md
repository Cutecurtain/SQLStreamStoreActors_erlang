# sql_stream_store_actors

Actor processes, the fold, and the cursor state machine. This application does not open a database and does not name a dialect.

A Postgres, MySQL, SQL Server, or SQLite package gives you the cursor adapter. This application does not. The in-memory cursor is `sql_stream_store_actors_cursor_memory`, in this application. There is no in-memory package and no HAL package.

## Depend

This comes in with whichever actors package you depend on. You do not usually list it yourself.

```erlang
{deps, [
    {sql_stream_store_actors, "1.0.0"}
]}.
```

That pulls `sql_stream_store_common` 1.0.0. It does not pull a driver, a store application, a crypto application, or a dialect package.

## Usage

Start the store you already use. Start the matching cursor adapter against the same database. Pass both handles in. After that, keep calling `sql_stream_store:*`. Actors do not call `ensure_schema`. They do not start `odbc`. They do not choose a dialect.

The cursor contract is [docs/cursor.md](../../docs/cursor.md).

## HAL and HTTP

There is no HAL package. HAL and HTTP have no cursor table. The `hal` profile is not the default test profile. It puts the in-memory store behind HAL and runs the actor cases through the HTTP client. The cursor is the ETS table.

```
rebar3 as hal ct --suite actors_SUITE
```

That profile depends on `sql_stream_store_in_memory`, `sql_stream_store_hal`, and `sql_stream_store_http`. None of those is a package dependency. `script/ci` does not run this profile. The other libraries do not have a separate HAL profile either.

`release_after_poison_event_gone` is skipped. HTTP `read_stream_head_version` is a backwards read. After `delete_message` of the only message, that page's last version is -1, not the stream version the delete left behind.

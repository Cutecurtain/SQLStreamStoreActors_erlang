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

# Cursor adapter contract

Frozen. A dialect implements this and nothing else. It does not fold, does not call `sql_stream_store`, and does not decide who starts. If this file and a dialect disagree, this file wins. If a dialect needs a change here, stop and report. Do not invent an op, a column, a bind, or a child table.

## Handle

`start_link/1` is not a callback. Every adapter returns `{ok, {cursor, Module, State}}` or `{error, term()}`.

`State` is a map. It contains `app`, the dialect application atom. The common module loads `filename:join(code:priv_dir(App), "actor_supervisor_cursor.sql")`. It does not name the application. A bare pid is not a map. Do not `maps:get` it.

`start_link/1` takes `#{connect => Fun}` where `Fun` is `fun(() -> {ok, Conn} | {error, term()})`. Postgres also takes `schema` (binary, default `<<"dbo">>`). SQL Server takes `schema` the same way. MySQL and SQLite have no schema key. The connection stays inside the adapter. Each call connects, runs, and closes. It does not take a connection from the store process.

Adapters call the driver as a remote call. A missing driver fails when that adapter is used, not when the common application compiles. `odbc` is OTP. The SQL Server application does not start it.

## Callbacks

```erlang
-callback exec(term(), binary(), [param()]) ->
    {ok, rows()} | {ok, non_neg_integer()} | duplicate | {error, term()}.
-callback exec_script(term(), binary()) -> ok | {error, term()}.
```

`param()` is `{text, binary()} | {int, integer()}`. There is no `{bytes, _}` param. `rows()` is a list of lists. Cells are `binary()`, `integer()`, `boolean()`, or `null`. The adapter does that conversion. The common module does not pattern-match on driver tuples.

Every `{int, N}` is a signed integer that must survive as a 64-bit value. `read_from_position` is a bigint. Do not bind it as a 32-bit integer. `read_from_version` is an integer column. Bind both `{int, _}` values as bigint / int8 / integer and let the SQL cast the version if the column is 32-bit.

`duplicate` is only a unique violation on `insert_cursor`. It is the atom `duplicate`, not `{error, duplicate}`. Any other error stays `{error, Reason}`. Do not map a missing table, a missing `streams` row, or a foreign-key failure to `duplicate`.

`exec_script/2` runs the `ensure` section. Postgres, MySQL, and SQLite can run it as one string. The SQL Server adapter splits batches if `odbc` rejects the script. That split is the adapter's. The SQL file stays in the dialect application.

## SQL file

`priv/actor_supervisor_cursor.sql`. Split on lines that are exactly `-- op: <name>`. A trailing CR is ignored. The op line is not part of the statement.

Ops, and only these ops:

| Op | Bind order | Result the machine uses |
| --- | --- | --- |
| `ensure` | none, via `exec_script/2` | `ok` |
| `read_cursor` | `{text, SupervisorIdOriginal}` | `[[read_from_version, read_from_position]]` or `{ok, []}` |
| `insert_cursor` | `{text, SupervisorIdOriginal}, {int, ReadFromVersion}, {int, ReadFromPosition}` | `{ok, N}` with `N >= 1`, or `duplicate`, or `{ok, 0}` |
| `update_cursor` | `{text, SupervisorIdOriginal}, {int, ReadFromVersion}, {int, ReadFromPosition}` | `{ok, N}` with `N >= 0` |

`read_cursor` column order is fixed: `read_from_version`, then `read_from_position`. Both cells are integers. The adapter does not name columns back to the machine. No row is `{ok, []}`.

`insert_cursor` looks up `streams.id_internal` from `id_original`. It does not take `id_internal` as a bind parameter. The common module does not have that integer. A missing `streams` row inserts nothing and returns `{ok, 0}`. Do not invent a row. A unique violation on the primary key is `duplicate`. Do not use `ON CONFLICT DO NOTHING` or `INSERT IGNORE` if that turns a clash into a zero count. Zero is the missing-stream result. A clash must be the atom `duplicate`.

`update_cursor` updates `read_from_version` and `read_from_position` for the supervisor whose `streams.id_original` is the text parameter. `{ok, 0}` means no row matched. That is not an error.

Placeholder syntax is the dialect's (`$1` or `?`). The order is the bind order above. Do not reorder.

`__schema__` is substituted only when the schema matches `^[A-Za-z_][A-Za-z0-9_]*$`. A file that contains `__schema__` and has no schema is an error. A file that does not contain the token does not need a schema. Postgres and SQL Server use the token. MySQL and SQLite do not.

## Table

One row per supervisor. No child column. No child op. No child foreign key.

```text
actor_supervisor_cursor (
  supervisor_id_internal  integer not null primary key
    references streams (id_internal) on delete cascade,
  read_from_version       integer not null,
  read_from_position      bigint not null
)
```

Casing of the table name, the column names, and `streams` follows that dialect's `streams` table. Do not invent a second casing. The logical names above are the contract. The physical names match the sibling file:

| Dialect | Streams table |
| --- | --- |
| postgres | `../SQLStreamStore_erlang/apps/sql_stream_store_postgres/priv/Tables.sql` |
| mysql | `../SQLStreamStore_erlang/apps/sql_stream_store_mysql/priv/Tables.sql` |
| sqlite | `../SQLStreamStore_erlang/apps/sql_stream_store_sqlite/priv/Tables.sql` |
| mssql | `../SQLStreamStore_erlang/apps/sql_stream_store_mssql/priv/CreateSchema.sql` |

`on delete cascade` drops the cursor row when the supervisor stream row is gone. Deleting a child stream row must not change the cursor. `ensure` is idempotent. It does not create `streams`. `streams` must already exist. `ensure` runs after the store schema, and after `ensure_schema` when the handle is wrapped.

The in-memory cursor is an ETS table in `sql_stream_store_actors`. It is not a dialect. It has no foreign key. Do not add `sql_stream_store_actors_in_memory`.

## Package

The dialect application depends only on `sql_stream_store_actors`. It does not depend on a driver, a store app, a crypto app, or another dialect. The test profile depends on that store app from Hex. The matching crypto app is a test-profile dependency only, added when the encrypted pass is run. Neither is a package dependency.

Fixture modules are symlinks into `../SQLStreamStore_erlang`. Do not copy them. Do not modify that repository or `../SQLEncryptedStreamStore_erlang`.

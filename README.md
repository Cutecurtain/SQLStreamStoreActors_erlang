# sql_stream_store_actors

Persisted actors on [SQL Stream Store](https://github.com/Cutecurtain/SQLStreamStore_erlang). Encryption, when wanted, is the wrapper in [SQLEncryptedStreamStore_erlang](https://github.com/Cutecurtain/SQLEncryptedStreamStore_erlang). This repository does not start a second store.

OTP 27 or newer. OTP `json` only. No parse transform. No driver in the common application.

Depend on the store you already use and the matching actors package. The others are not pulled in. Encryption is optional and is not pulled in by the actors package.

| Application | What it is |
| --- | --- |
| [sql_stream_store_actors](apps/sql_stream_store_actors/README.md) | Actor processes and the cursor state machine. Every dialect package depends on this. |
| [sql_stream_store_actors_postgres](apps/sql_stream_store_actors_postgres/README.md) | Postgres cursor adapter |
| [sql_stream_store_actors_mysql](apps/sql_stream_store_actors_mysql/README.md) | MySQL cursor adapter |
| [sql_stream_store_actors_mssql](apps/sql_stream_store_actors_mssql/README.md) | SQL Server cursor adapter |
| [sql_stream_store_actors_sqlite](apps/sql_stream_store_actors_sqlite/README.md) | SQLite cursor adapter |

There is no `sql_stream_store_actors_in_memory` and no `sql_stream_store_actors_hal`. The in-memory cursor is an ETS table in the common application. HAL and HTTP use the dialect behind the store, or the memory cursor. The common application's `hal` profile is not the default test profile and is not part of `script/ci`. It runs the actor cases through the HTTP client of a HAL listener on the in-memory store.

The cursor contract is [docs/cursor.md](docs/cursor.md). The event contract is [docs/events.md](docs/events.md). It does not change the cursor.

# Usage

Start the store you already use. Create its schema. Start the matching cursor adapter against the same database and call `ensure_schema` once. Pass both handles in. After that, keep calling `sql_stream_store:*`. Actors do not call `ensure_schema`. They do not start `odbc`. They do not choose a dialect.

The stream id is the identity. Restart reads that stream. The init arguments are not the state. The mailbox is not persisted.

Postgres is the shape. The other dialects use the connect fun from that store's README. The callback is in [sql_stream_store_actors](apps/sql_stream_store_actors/README.md).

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

{ok, Counter} = sql_stream_store_actors:start_link(#{
    store => Store,
    cursor => Cursor,
    id => <<"counter-1">>,
    module => counter
}),
ok = sql_stream_store_actors:command(Counter, {add, 1}),
1 = sql_stream_store_actors:command(<<"counter-1">>, get).
```

`command/2` accepts the pid or, when the registration is global, the stream id. The default registration is global. The name is the id.

Encryption is the wrapper, not a second store. Start the key adapter, wrap, call `ensure_schema` on the wrapper, and pass that handle in. The cursor still uses `connect`. It does not go through the wrapper. There is no key table on HAL.

```erlang
{ok, Keys} = sql_stream_store_crypto_postgres:start_link(#{
    connect => Connect,
    schema => <<"dbo">>
}),
{ok, Store} = sql_stream_store_crypto:start_link(EventStore, #{keys => Keys}),
ok = sql_stream_store_crypto:ensure_schema(Store).
```

`crypto_shred` deletes the key. A later start of that id does not run. A supervisor whose child key is gone appends `child_closed` on its own stream and stays up. `shred_tree/2` shreds children first, then the parent. A process that is already running is not stopped.

# Example

[examples/chat](examples/chat/README.md) is a lobby. The server command picks the dialect and whether the store is wrapped. A client joins with a name, reads the history, and sees who is typing. `crash` kills the room actor. The next start calls `init/1`, then `handle_event/2`. The messages are there. Typing is not. It was never written.

# Building

```
rebar3 compile
```

That compiles every application. It does not fetch a driver. Do not run the test profile from this root. That would lock every store package into the umbrella lock.

Each application is tested from its own directory. `script/ci` does that. GitHub runs it on a push or a pull request to `main`. A change that only updates a version runs that application's suite. A common version runs every application. Any other diff runs every suite.

Postgres, MySQL, and SQL Server need Docker. SQL Server also needs ODBC Driver 18. A missing Docker daemon is a report, not a skipped assertion. Each suite removes the container it used. SQLite does not start one.

A dialect test checks out this repository's actors package, so it tests this tree and not the Hex release. `script/ci` creates that checkout. Store and crypto packages come from Hex. Fixture modules are not published. The suite symlinks the sibling fixture. Do not copy it. Do not modify `../SQLStreamStore_erlang`.

The cross-store check is separate. It runs one actor script on every store and compares the streams, the directory, and the cursor version. It is not part of root `rebar3 ct`, because that lock would pin every driver. `script/ci` runs it after the application suites.

# Upgrades

1.2.0 is a boot version. It has no `.appup`. A node on 1.1.0 or 1.0.0 cannot relup to it. Restart onto 1.2.0.

Store and crypto 1.0.0 have no upgrade support. That arrived in their 1.1.0, and that version has no `.appup` either. An actors appup cannot relup those applications. 1.1.1 cannot carry the dependency change.

1.2.1 must not be used. 1.2.1, 1.2.2, 1.2.3, and 1.2.4 were not published. The supported upgrade paths to 1.3.0 are 1.2.5 and 1.2.0. `sql_stream_store_actors.appup` uses `sql_stream_store_actors_appup:upgrade/0` on the way up and `downgrade/0` on the way down. Upgrade loads io before runtime. Downgrade loads runtime before io. Do not restart the application for that upgrade. The Extra is `{sql_stream_store_actors, upgrade}`.

`read_forwards/3` stays in 1.3.0. Removing it before this version is tagged opens an undef window on those upgrade paths. Drop it in the next minor.

The dialect adapters stayed at 1.2.0 through actors 1.2.5. Each adapter package is 1.3.0 and has `.appup` from 1.2.0, up and down. The adapter is not a process. The instruction is `load_module`.

# Publishing

Publish from the application directory. `rebar3 hex publish --app` at this root uses the umbrella lock, and that lock would pin every driver. `sql_stream_store_actors` goes first. The dialect packages depend on it.

```
script/hex-build sql_stream_store_actors --unpack
script/hex-publish sql_stream_store_actors
script/hex-publish sql_stream_store_actors_postgres
```

`hex-build` writes the tarball under that application's `_build` directory. `--unpack` leaves the files there so the requirements can be checked before publishing. Do not publish a package that depends on more than one dialect.

That publishes the package, not the docs. edoc cannot read the markdown backticks in the module comments, so `rebar3 hex publish` fails while generating documentation. The docs config is in each application's `rebar.config` for when those comments are accepted.

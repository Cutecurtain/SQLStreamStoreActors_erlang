# sql_stream_store_actors

Persisted actors on [SQL Stream Store](https://github.com/Cutecurtain/SQLStreamStore_erlang). Encryption, when wanted, is the wrapper in [SQLEncryptedStreamStore_erlang](https://github.com/Cutecurtain/SQLEncryptedStreamStore_erlang). This repository does not start a second store.

OTP 27 or newer. OTP `json` only. No parse transform. No driver in the common application.

Depend on the store you already use and the matching actors package. The others are not pulled in. Encryption is optional and is not pulled in by the actors package.

| Application | What it is |
| --- | --- |
| [sql_stream_store_actors](apps/sql_stream_store_actors/README.md) | Actor processes, fold, and the cursor state machine. Every dialect package depends on this. |
| [sql_stream_store_actors_postgres](apps/sql_stream_store_actors_postgres/README.md) | Postgres cursor adapter |
| [sql_stream_store_actors_mysql](apps/sql_stream_store_actors_mysql/README.md) | MySQL cursor adapter |
| [sql_stream_store_actors_mssql](apps/sql_stream_store_actors_mssql/README.md) | SQL Server cursor adapter |
| [sql_stream_store_actors_sqlite](apps/sql_stream_store_actors_sqlite/README.md) | SQLite cursor adapter |

There is no `sql_stream_store_actors_in_memory` and no `sql_stream_store_actors_hal`. The in-memory cursor is an ETS table in the common application. HAL and HTTP use the dialect behind the store, or the memory cursor. The common application's `hal` profile is not the default test profile and is not part of `script/ci`. It runs the actor cases through the HTTP client of a HAL listener on the in-memory store.

The cursor contract is [docs/cursor.md](docs/cursor.md).

# Building

```
rebar3 compile
```

That compiles every application. It does not fetch a driver. Do not run the test profile from this root. That would lock every store package into the umbrella lock.

Each application is tested from its own directory. `script/ci` does that. GitHub runs it on a push or a pull request to `main`. A change that only updates a version runs that application's suite. A common version runs every application. Any other diff runs every suite.

Postgres, MySQL, and SQL Server need Docker. SQL Server also needs ODBC Driver 18. A missing Docker daemon is a report, not a skipped assertion. Each suite removes the container it used. SQLite does not start one.

Until `sql_stream_store_actors` is on Hex, a dialect test needs a checkout. `script/ci` creates it. Fixture modules are not published. The suite symlinks the sibling fixture. Do not copy it. Do not modify `../SQLStreamStore_erlang`.

The cross-store check is separate. It runs one actor script on every store and compares the streams, the directory, and the cursor version. It is not part of root `rebar3 ct`, because that lock would pin every driver. `script/ci` runs it after the application suites.

# Publishing

Publish from the application directory. `rebar3 hex publish --app` at this root uses the umbrella lock, and that lock would pin every driver. `sql_stream_store_actors` goes first. The dialect packages depend on it.

```
script/hex-build sql_stream_store_actors --unpack
script/hex-publish sql_stream_store_actors
script/hex-publish sql_stream_store_actors_postgres
```

`hex-build` writes the tarball under that application's `_build` directory. `--unpack` leaves the files there so the requirements can be checked before publishing. Do not publish a package that depends on more than one dialect.

That publishes the package, not the docs. edoc cannot read the markdown backticks in the module comments, so `rebar3 hex publish` fails while generating documentation. The docs config is in each application's `rebar.config` for when those comments are accepted.

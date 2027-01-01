# Changelog

## 1.3.0

- Boot replay applies one read page and drops it. The default page is 256. `page_size` in the application environment sets the node default. The same key on `start_link/1` overrides that actor. A child started by the library uses the parent's page size.
- A `page_size` that is not an integer from 1 through 10000 fails the start with `{bad_page_size, page_size}`. The error does not include the value.
- `notify_committed/3`, `read_committed/2`, and `shred_tree/3` use the same page fold. They do not collect the rest of the stream.
- Claim still uses the version read before the fold. A write during replay still stops the start with `wrong_expected_version`. There is no catch-up and no domain snapshot. The domain stream is still read from version 0.
- `.appup` from 1.2.5 and from 1.2.0, up and down. Those are the supported upgrade paths. 1.2.1, 1.2.2, 1.2.3, and 1.2.4 were not published. Upgrade loads `sql_stream_store_actors_io` before runtime. Downgrade loads runtime before io. Runtime is loaded before the handler on the way up.
- A commit of several events is notified in stream order. The previous page fold reversed that batch.
- `read_forwards/3` stays in 1.3.0. A 1.2.5 or 1.2.0 runtime still calls it after the new io is loaded and before the new runtime is loaded. Removing it now is an undef window. Loading the new runtime first is also undef, because 1.2.5 and 1.2.0 io have no `fold_forwards/6`. Drop `read_forwards/3` in the next minor, when 1.3.0 is the upgrade source.
- A supervisor with no shell keeps the runtime map in `sql_stream_store_actors_tree`. That process implements `format_status/1` and legacy `format_status/2`, so status hides the domain and the last message.
- The dialect adapters `sql_stream_store_actors_postgres`, `sql_stream_store_actors_mysql`, `sql_stream_store_actors_mssql`, and `sql_stream_store_actors_sqlite` are 1.3.0. Each has `.appup` from 1.2.0, up and down. Those packages stayed at 1.2.0 through actors 1.2.5, so there is no 1.2.5 adapter path. The adapter is not a process. The instruction is `load_module`.
- Adapter `start_link/1`, `exec/3`, and `exec_script/2` errors do not include the connect fun, the option map, the cursor state, or bind parameters. Those terms can close over a password or carry payload.
- Adapters are not processes, so OTP does not call their `format_status/1`. Actor and tree status already hide the runtime map, including the cursor. A caller that prints a cursor state can call the adapter `format_status/1` to hide `connect`.
- Postgres `exec/3` and `exec_script/2` query errors are `{error, {SQLSTATE, Codename}}`. Message and Extra are dropped. Postgres DETAIL often contains `Failing row contains (...)`, which can be payload. A unique violation on `insert_cursor` is still the atom `duplicate`. A driver atom such as `closed` stays `{error, closed}`. Any other driver term is `{error, query_failed}`. An unexpected query result is `{error, unexpected_result}`.
- A Postgres connect fun that returns neither `{ok, Conn}` nor `{error, Reason}` is `{error, bad_connect}`. The return value is not included. A SQLite connect fun that does the same is `{error, unexpected_connect}`.
- SQLite `start_link/1` with a bad option map returns `{error, bad_options}`, the same atom as the other adapters. It no longer returns `{error, badarg}`.
- Ephemeral Ticket's store factory forwards `{error, Reason}` from `sql_stream_store_actors_sqlite:start_link/1` and from the Postgres adapter. It does not match `badarg`. A caller that matches `{error, badarg}` from the SQLite adapter must match `{error, bad_options}`. A caller that matches the epgsql tuple, `{bad_connect, Other}`, or `{unexpected_connect, Other}` must use the forms above.

## 1.2.5

- Patch appup loads `sql_stream_store_actors_runtime` before updating the handler, so an older runtime never receives `{domain, Domain}`. Downgrade updates the handler first.
- Runtime accepts both a wrapped domain and a bare domain from a handler that has not been updated yet.
- `drop_legacy_domain_table/0` logs a warning without table contents when deletion fails.
- `handler_state/1` raises a sanitized reason. The raw handler crash is not kept.
- Patch `.appup` from 1.2.0, 1.2.1, 1.2.2, 1.2.3, and 1.2.4. The Extra is `{sql_stream_store_actors, upgrade}`.

## 1.2.4

- `drop_legacy_domain_table/0` is idempotent. A race, or a table owned by another process, does not raise `badarg`.
- `handler_state/1` matches the `{error, ...}` that `gen_event:call` returns when the handler is missing or has crashed. That tuple is not stored as the domain.
- After a successful append, a failed domain refresh keeps the last copy and still replies success. The events are already saved.
- Patch `.appup` from 1.2.0, 1.2.1, 1.2.2, and 1.2.3. The Extra is `{sql_stream_store_actors, upgrade}`.

## 1.2.3

- `with_domain` no longer swallows a handler read failure. A failed read crashes instead of leaving a stale domain copy.
- A relup from unpublished 1.2.1 deletes the leftover public table `sql_stream_store_actors_domain` if it still exists.
- Tests put the secret back into the domain and fail if masking is removed.
- Patch `.appup` from 1.2.0, 1.2.1, and 1.2.2. The Extra is `{sql_stream_store_actors, upgrade}`.

## 1.2.2

- Do not use 1.2.1. That release kept actor domain data in a public ETS table, left entries behind after a normal stop, shutdown, or kill, and let any process read the plaintext domain.
- The domain copy now lives only in the actor process state. There is no global table. Unknown `format_status` arguments are masked.
- Patch `.appup` from 1.2.0 and from 1.2.1. The Extra is `{sql_stream_store_actors, upgrade}`.

## 1.2.1

- Do not use this release.
- `sql_stream_store_actors_gen_server` implements `format_status/1` and legacy `format_status/2`. OTP calls the shell, so a user module `format_status` now runs. Without a user callback, the default hides domain state and the last message.
- The gen_statem shell, the supervisor shell, and the event handler do the same.
- Patch `.appup` from 1.2.0.

## 1.2.0

- Boot version. No `.appup`. Restart onto 1.2.0.

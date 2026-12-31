# Changelog

## 1.2.1

- `sql_stream_store_actors_gen_server` implements `format_status/1` and legacy `format_status/2`. OTP calls the shell, so a user module `format_status` (for example Ephemeral Ticket) now runs. Without a user callback, the default hides domain state and the last message.
- The gen_statem shell, the supervisor shell, and the event handler do the same. Domain state lives in the handler; a crash there no longer dumps that state unredacted.
- Patch `.appup` from 1.2.0. Process state is unchanged, so `code_change` does not rewrite the domain. The Extra is `{sql_stream_store_actors, upgrade}`.

## 1.2.0

- Boot version. No `.appup`. Restart onto 1.2.0.

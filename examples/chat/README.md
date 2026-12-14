# Chat

A lobby on a persisted actor. Messages are events. Typing is not written. Restart calls `init/1`, then `handle_event/2`, not `fold/2`. The history is the handler. The process is not.

Two shells, from this directory.

```
./server sqlite
./client Alice
./client Bob
```

`./server` takes the dialect and, optionally, `encrypted`.

```
./server postgres
./server postgres encrypted
./server mysql
./server mysql encrypted
./server mssql
./server mssql encrypted
./server sqlite
./server sqlite encrypted
```

Postgres, MySQL, and SQL Server containers are started if they are not already running. The container is removed when `./server` or `./smoke` exits, including Ctrl-C. A volume keeps the database, so the next start reads the same stream. SQL Server needs ODBC Driver 18. SQLite has no container. The files stay in `data/`. Plain and encrypted do not share a database. A wrapped read of a plaintext stream fails, and the reverse is an envelope, not a message.

The client joins with any name. It is given the history. The first keystroke tells the other clients that this one is typing. Enter sends. That line is a `<<"said">>` fact, a caller-chosen type, not a state event. Typing is not written.

On the server shell:

```
crash
```

That kills the room actor. The hub starts it again. Restart calls `init/1`, then `handle_event/2`, not `fold/2`. The history comes back. Typing is gone. The sockets stay up, so the clients are told.

Ctrl-C the server process and run `./server` the same way. The clients wait and join again. The new process was not given the old list. It called `init/1`, then `handle_event/2`.

`history` prints the handler. The stream version is ahead of the message count. Claims and renewals are on the same stream. They are not delivered to this callback. They are not messages.

`chat_room` is the callback. The event contract is [docs/events.md](../../docs/events.md). The cursor contract is [docs/cursor.md](../../docs/cursor.md). The cursor is the dialect adapter. Encryption is the wrapper around the store. The cursor does not go through the wrapper. The actor does not branch on either.

This directory is its own rebar3 project. Do not compile it from the repository root. That lock would pin every driver. `script/prepare` links checkouts of this repository and the sibling store and crypto repos. Drivers come from Hex.

## Scripted check

```
./smoke sqlite
./smoke postgres encrypted
```

Same protocol as the client, no terminal. It says a line, sends typing, crashes the actor, and reads the history back from a new process. The smoke stream is `smoke`, not `lobby`.

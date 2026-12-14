# Chat

One supervisor stream. The server uses `<<"lobby">>`. Smoke uses `<<"smoke">>`. The callback is `chat_lobby`. It is a `sql_stream_store_actors_supervisor` with no domain handler. It does not reimplement directory rules.

One room child. The child stream id is `<<Id/binary, "/room">>`. It is not a protocol field. The room callback is `chat_room`. A sent line is a `<<"said">>` fact, body `#{<<"from">> => From, <<"text">> => Text}`. The name on the wire stays the lobby name.

The hub is the socket process. It is not an actor. It starts the supervisor, then opens that one child. A later start of the supervisor opens the child from the directory. The hub does not open the child again if it is already open.

Messages are events. Typing is not written. Restart of an actor calls `init/1`, then `handle_event/2`. There is no `fold/2`. The history is the handler. The process is not.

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

On the server shell: `crash`, `history`, `who`, `quit`.

```
crash
```

`crash` kills the room actor, not the supervisor. The tree is `transient` and `one_for_one`, so the tree starts the room again. The hub does not `start_link` the room. Typing is not written. It does not survive the crash. The sockets stay up. Clients are told with the existing `rebuilt` message.

Ctrl-C the server process and run `./server` the same way. The clients wait and join again. The new supervisor opens the same child from the directory. The hub does not open it again. The room was not given the old list. It called `init/1`, then `handle_event/2`.

`history` prints the handler. The stream version is the room stream. It is ahead of the message count. Claims and renewals are on that room stream. They are not messages. The parent stream has `child_opened` and does not have `<<"said">>`. The child stream has `<<"said">>` and does not have `child_opened`.

`who` prints who is connected. `quit` stops this shell.

The event contract is [docs/events.md](../../docs/events.md). The cursor contract is [docs/cursor.md](../../docs/cursor.md). The cursor is the dialect adapter. Encryption is the wrapper around the store. The cursor does not go through the wrapper. The actor does not branch on either.

This directory is its own rebar3 project. Do not compile it from the repository root. That lock would pin every driver. `script/prepare` links checkouts of this repository and the sibling store and crypto repos. Drivers come from Hex.

## Scripted check

```
./smoke sqlite
./smoke postgres encrypted
```

Same protocol as the client, no terminal. It says a line, sends typing, crashes the room actor, and reads the history back from a new process. Typing is not written, so it is not in that history. The smoke stream is `<<"smoke">>`, not `<<"lobby">>`.

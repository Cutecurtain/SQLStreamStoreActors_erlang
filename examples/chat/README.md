# Chat

One supervisor stream. The server uses `<<"lobby">>`. Smoke uses `<<"smoke">>`. The callback is `chat_lobby`. It is a `sql_stream_store_actors_supervisor` with no domain handler. It does not reimplement directory rules.

One room child. The child stream id is `<<Id/binary, "/room">>`. It is not a protocol field. The room callback is `chat_room`. A sent line is a `<<"said">>` fact, body `#{<<"from">> => From, <<"text">> => Text}`. Joining is `<<"joined">>`, leaving is `<<"left">>`, starting to write is `<<"typing">>`, stopping is `<<"idle">>`. Those bodies are `#{<<"from">> => Name}`. The name on the wire stays the lobby name.

The hub is the socket process. It is not an actor. It starts the supervisor, then opens that one child. A later start of the supervisor opens the child from the directory. The hub does not open the child again if it is already open.

Join, leave, typing, idle, and said are events. Restart of an actor calls `init/1`, then `handle_event/2`. There is no `fold/2`. The history is the handler. The process is not.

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

The client joins with any name. It is given the history. Joining, leaving, starting to write, and stopping are facts, the same way a sent line is. The first keystroke tells the other clients that this one is typing. Enter sends. Those types are caller-chosen, not state events.

On the server shell: `crash`, `history`, `who`, `quit`.

```
crash
```

`crash` kills the room actor, not the supervisor. The tree is `transient` and `one_for_one`, so the tree starts the room again. The hub does not `start_link` the room. Anyone who was typing is recorded as `<<"idle">>`. The sockets stay up. Clients are told with the existing `rebuilt` message, and that history includes the chat facts.

Ctrl-C the server process and run `./server` the same way. The clients wait and join again. The new supervisor opens the same child from the directory. The hub does not open it again. The room was not given the old list. It called `init/1`, then `handle_event/2`.

`history` prints the handler. The stream version is the room stream. It is ahead of the event count. Claims and renewals are on that room stream. They are not chat events. The parent stream has `child_opened` and does not have `<<"said">>`, `<<"joined">>`, `<<"left">>`, `<<"typing">>`, or `<<"idle">>`. The child stream has those chat facts and does not have `child_opened`.

`who` prints who is connected. `quit` stops this shell.

The event contract is [docs/events.md](../../docs/events.md). The cursor contract is [docs/cursor.md](../../docs/cursor.md). The cursor is the dialect adapter. Encryption is the wrapper around the store. The cursor does not go through the wrapper. The actor does not branch on either.

This directory is its own rebar3 project. Do not compile it from the repository root. That lock would pin every driver. `script/prepare` links checkouts of this repository and the sibling store and crypto repos. Drivers come from Hex.

## Scripted check

```
./smoke sqlite
./smoke postgres encrypted
```

Same protocol as the client, no terminal. It says a line, sends typing, crashes the room actor, and reads the history back from a new process. Join, leave, typing, and idle are in that history. The smoke stream is `<<"smoke">>`, not `<<"lobby">>`.
